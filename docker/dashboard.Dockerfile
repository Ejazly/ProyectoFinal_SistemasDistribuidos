# Dashboard en tiempo real: contenedor propio (Bulkhead). Solo necesita gRPC.
FROM python:3.11.9-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/gen PORT=8000
WORKDIR /app

COPY requirements-dashboard.txt .
RUN pip install --no-cache-dir -r requirements-dashboard.txt

COPY proto/ proto/
RUN mkdir -p gen && python -m grpc_tools.protoc -I proto \
      --python_out=gen --grpc_python_out=gen proto/pipeline.proto proto/datos.proto

COPY dashboard/ dashboard/

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)" || exit 1
CMD ["python", "dashboard/app.py"]
