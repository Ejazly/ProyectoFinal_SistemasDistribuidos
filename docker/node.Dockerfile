# Imagen de nodo preparada para los tres modelos (lineal, MLP, CNN). Solo CPU.
FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app:/app/gen \
    DATA_DIR=/data \
    RESULTS_DIR=/results \
    CHECKPOINT_DIR=/checkpoints \
    HEALTH_PORT=8080

WORKDIR /app

# 1) Dependencias con versión exacta (capa que casi no cambia -> se reutiliza la caché).
COPY requirements-node.txt .
RUN pip install --no-cache-dir -r requirements-node.txt

# 2) Código generado a partir del contrato gRPC.
COPY proto/ proto/
RUN mkdir -p gen && python -m grpc_tools.protoc -I proto \
      --python_out=gen --grpc_python_out=gen proto/pipeline.proto proto/datos.proto

# 3) Código del nodo y plantillas de pipeline.
COPY common/ common/
COPY worker/ worker/
COPY pipelines/ pipelines/

RUN mkdir -p /data /results /checkpoints

EXPOSE 8080

# El nodo está "sano" solo cuando tiene los datos y ya se registró con el coordinador.
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=2)" || exit 1

CMD ["python", "-m", "worker.main"]
