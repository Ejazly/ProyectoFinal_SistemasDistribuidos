# Imagen para preparar los datos UNA vez (nuScenes mini -> objetos.csv + recortes.npy).
# nuscenes-devkit 1.1.11 depende de versiones viejas (p. ej. matplotlib<3.6) que solo traen
# ruedas precompiladas hasta Python 3.10; por eso esta imagen usa 3.9 (las demás, 3.11).
FROM python:3.9.19-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app
WORKDIR /app

# nuscenes-devkit importa OpenCV, que necesita estas bibliotecas del sistema.
RUN apt-get update && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-preparar.txt .
RUN pip install --default-timeout=120 --no-cache-dir -r requirements-preparar.txt

COPY scripts/preparar_datos.py scripts/preparar_datos.py
ENTRYPOINT ["python", "scripts/preparar_datos.py", "--nuscenes", "/nuscenes", "--salida", "/data"]
