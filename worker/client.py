"""Cliente gRPC del nodo hacia el coordinador.

Cada llamada lleva un plazo (timeout) y las importantes usan retry con backoff.
"""
import json
import logging

import grpc

import pipeline_pb2 as pb
import pipeline_pb2_grpc as pb_grpc
from worker.retry import call_with_retry

log = logging.getLogger("client")


class CoordinatorClient:
    def __init__(self, settings):
        self.s = settings
        self.channel = grpc.insecure_channel(settings.coordinator_addr)
        self.stub = pb_grpc.CoordinatorStub(self.channel)

    def _retry(self, fn, what, max_attempts=None):
        return call_with_retry(fn, max_attempts=max_attempts or self.s.retry_max_attempts,
                               base=self.s.retry_base_s, cap=self.s.retry_cap_s, what=what)

    def register(self, cpus: int, memory_mb: int) -> pb.RegisterReply:
        req = pb.NodeInfo(node_id=self.s.node_id, cpus=cpus, memory_mb=memory_mb, slots=self.s.slots)
        return self._retry(lambda: self.stub.RegisterNode(req, timeout=self.s.call_timeout_s), "RegisterNode")

    def heartbeat(self, running_jobs, ready: bool) -> pb.HeartbeatReply:
        # Sin retry: si falla, el siguiente latido ya va en camino.
        req = pb.HeartbeatRequest(node_id=self.s.node_id, running_jobs=list(running_jobs), ready=ready)
        return self.stub.Heartbeat(req, timeout=self.s.call_timeout_s)

    def request_job(self, free_slots: dict):
        req = pb.JobRequest(node_id=self.s.node_id, free_slots=free_slots)
        a = self._retry(lambda: self.stub.RequestJob(req, timeout=self.s.call_timeout_s), "RequestJob",
                        max_attempts=2)
        if not a.has_job:
            return None
        return {
            "job_id": a.job_id,
            "model_type": a.model_type,
            "config": json.loads(a.config_json or "{}"),
            "seed": a.seed,
            "data_version": a.data_version,
            "timeout_s": a.timeout_s,
            "attempt": a.attempt,
        }

    def report_progress(self, job_id, epoch, total_epochs, loss):
        # Mejor esfuerzo: perder un reporte de progreso no afecta el resultado.
        req = pb.ProgressReport(node_id=self.s.node_id, job_id=job_id, epoch=epoch,
                                total_epochs=total_epochs, loss=loss)
        try:
            self.stub.ReportProgress(req, timeout=2)
        except grpc.RpcError:
            pass

    def report_result(self, outcome) -> pb.Ack:
        req = pb.JobResult(
            node_id=self.s.node_id,
            job_id=outcome.job_id,
            success=outcome.success,
            metrics_json=json.dumps(outcome.metrics or {}),
            model_path=outcome.model_path,
            train_seconds=outcome.train_seconds,
            error=outcome.error,
            retryable=outcome.retryable,
        )
        return self._retry(lambda: self.stub.ReportResult(req, timeout=self.s.call_timeout_s), "ReportResult")
