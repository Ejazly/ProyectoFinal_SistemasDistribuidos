# Coordinador real: servicio gRPC + cola persistente en SQLite (volumen coord_state -> /state).
FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/gen \
    DB_PATH=/state/coordinador.db PORT=50051
WORKDIR /app

COPY requirements-coordinador.txt .
RUN pip install --no-cache-dir -r requirements-coordinador.txt

COPY proto/ proto/
RUN mkdir -p gen && python -m grpc_tools.protoc -I proto \
      --python_out=gen --grpc_python_out=gen proto/pipeline.proto proto/datos.proto

COPY common/ common/
COPY coordinator/ coordinator/

RUN mkdir -p /state
VOLUME ["/state"]
EXPOSE 50051
CMD ["python", "coordinator/server.py"]
