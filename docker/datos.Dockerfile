# Servicio de datos: la base de datos central (SQLite) levantada como servicio gRPC (:50052).
FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/gen \
    BD_PATH=/bd/datos.db DATA_DIR=/data PORT=50052
WORKDIR /app

COPY requirements-datos.txt .
RUN pip install --no-cache-dir -r requirements-datos.txt

COPY proto/ proto/
RUN mkdir -p gen && python -m grpc_tools.protoc -I proto \
      --python_out=gen --grpc_python_out=gen proto/datos.proto

COPY servicio_datos/ servicio_datos/

RUN mkdir -p /bd
VOLUME ["/bd"]
EXPOSE 50052
# Sano = responde por gRPC y ya tiene los datos cargados.
HEALTHCHECK --interval=15s --timeout=5s --start-period=60s --retries=3 \
  CMD python -c "import grpc, datos_pb2 as p, datos_pb2_grpc as g; import sys; s=g.DatosStub(grpc.insecure_channel('127.0.0.1:50052')); sys.exit(0 if s.Salud(p.Vacio(), timeout=3).listo else 1)" || exit 1
CMD ["python", "servicio_datos/servidor.py"]
