"""Preparación de datos (una sola vez, antes de medir): nuScenes mini -> data/

Genera:
  objetos.csv   una fila por objeto anotado (distancia, tamaño, categoría, visibilidad,
                puntos de lidar/radar, velocidad, escena y split)
  recortes.npy  recorte 64x64 de cada objeto en la cámara que mejor lo ve + su grupo
  VERSION.json  data_version, conteos y SHA-256 de los archivos (para comprobar que
                todos los nodos tienen exactamente los mismos datos)

Partición POR ESCENA: toda una escena va a un solo split (train / val / test). Los
cuadros consecutivos de una escena se parecen muchísimo; repartirlos al azar haría
que el modelo viera en entrenamiento casi lo mismo que en prueba.

Uso:
  python scripts/preparar_datos.py --nuscenes /nuscenes --salida /data
  python scripts/preparar_datos.py --sintetico --salida /data      (sin nuScenes, solo para probar)
"""
import argparse
import hashlib
import json
import os
import sys
import time

import numpy as np
import pandas as pd

# Partición fija (sin azar). val = mini_val oficial; test = 2 escenas fijas de mini_train.
SPLIT_ESCENAS = {
    "scene-0061": "train", "scene-0553": "train", "scene-0757": "train",
    "scene-0796": "train", "scene-1077": "train", "scene-1100": "train",
    "scene-0103": "val", "scene-0916": "val",
    "scene-0655": "test", "scene-1094": "test",
}
SPLITS = ("train", "val", "test")
GRUPOS = ("vehiculo", "peaton", "otros")
CAMARAS = ("CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT", "CAM_BACK", "CAM_BACK_LEFT", "CAM_BACK_RIGHT")
COLUMNAS = ["id", "escena", "split", "categoria", "grupo", "distancia", "ancho", "largo", "alto",
            "visibilidad", "puntos_lidar", "puntos_radar", "velocidad", "idx_recorte"]
LADO_MINIMO_PX = 16


def grupo_de(categoria: str) -> str:
    if categoria.startswith("vehicle."):
        return "vehiculo"
    if categoria.startswith("human.pedestrian."):
        return "peaton"
    return "otros"


def dtype_recortes(tam):
    return np.dtype([("img", np.uint8, (tam, tam, 3)), ("grupo", np.int8),
                     ("split", np.int8), ("id", "S32")])


# ---------------------------------------------------------------------------
# nuScenes real
# ---------------------------------------------------------------------------
def preparar_nuscenes(ruta, tam):
    from nuscenes.nuscenes import NuScenes
    from nuscenes.utils.geometry_utils import BoxVisibility, view_points
    from PIL import Image

    nusc = NuScenes(version="v1.0-mini", dataroot=ruta, verbose=True)
    filas, recortes = [], []
    for escena in nusc.scene:
        nombre = escena["name"]
        if nombre not in SPLIT_ESCENAS:
            raise SystemExit(f"la escena {nombre} no está en SPLIT_ESCENAS; revisar la partición")
        split = SPLIT_ESCENAS[nombre]
        token = escena["first_sample_token"]
        print(f"  {nombre} -> {split}", flush=True)
        while token:
            sample = nusc.get("sample", token)
            sd_lidar = nusc.get("sample_data", sample["data"]["LIDAR_TOP"])
            ego = np.array(nusc.get("ego_pose", sd_lidar["ego_pose_token"])["translation"][:2])

            # Para cada anotación: la cámara donde su caja 2D tiene mayor área.
            mejor = {}   # ann_token -> (area, ruta_imagen, (x0, y0, x1, y1))
            for cam in CAMARAS:
                ruta_img, cajas, K = nusc.get_sample_data(sample["data"][cam], box_vis_level=BoxVisibility.ANY)
                sd_cam = nusc.get("sample_data", sample["data"][cam])
                ancho_img, alto_img = sd_cam["width"], sd_cam["height"]
                for caja in cajas:
                    pts = view_points(caja.corners(), K, normalize=True)[:2]
                    x0, y0 = max(0, pts[0].min()), max(0, pts[1].min())
                    x1, y1 = min(ancho_img, pts[0].max()), min(alto_img, pts[1].max())
                    area = (x1 - x0) * (y1 - y0)
                    if x1 - x0 >= LADO_MINIMO_PX and y1 - y0 >= LADO_MINIMO_PX and area > mejor.get(caja.token, (0,))[0]:
                        mejor[caja.token] = (area, ruta_img, (x0, y0, x1, y1))

            imagenes = {}
            for ann_token in sample["anns"]:
                ann = nusc.get("sample_annotation", ann_token)
                if ann["num_lidar_pts"] + ann["num_radar_pts"] == 0:
                    continue                    # ningún sensor lo vio
                ancho, largo, alto = ann["size"]
                vel = nusc.box_velocity(ann_token)[:2]
                vel = 0.0 if np.any(np.isnan(vel)) else float(np.linalg.norm(vel))
                idx = -1
                if ann_token in mejor:
                    _, ruta_img, caja2d = mejor[ann_token]
                    if ruta_img not in imagenes:
                        imagenes[ruta_img] = Image.open(ruta_img).convert("RGB")
                    idx = len(recortes)
                    recortes.append((recortar(imagenes[ruta_img], caja2d, tam), grupo_de(ann["category_name"]),
                                     split, ann_token))
                filas.append({
                    "id": ann_token, "escena": nombre, "split": split, "categoria": ann["category_name"],
                    "grupo": grupo_de(ann["category_name"]),
                    "distancia": float(np.linalg.norm(np.array(ann["translation"][:2]) - ego)),
                    "ancho": float(ancho), "largo": float(largo), "alto": float(alto),
                    "visibilidad": int(ann["visibility_token"]),
                    "puntos_lidar": int(ann["num_lidar_pts"]), "puntos_radar": int(ann["num_radar_pts"]),
                    "velocidad": vel, "idx_recorte": idx,
                })
            token = sample["next"]
    return pd.DataFrame(filas, columns=COLUMNAS), empaquetar(recortes, tam)


def recortar(img, caja, tam):
    """Recorte cuadrado (lado = máximo de la caja, centrado), redimensionado a tam x tam."""
    from PIL import Image
    x0, y0, x1, y1 = caja
    cx, cy, lado = (x0 + x1) / 2, (y0 + y1) / 2, max(x1 - x0, y1 - y0)
    recorte = img.crop((int(cx - lado / 2), int(cy - lado / 2), int(cx + lado / 2), int(cy + lado / 2)))
    return np.asarray(recorte.resize((tam, tam), Image.BILINEAR), dtype=np.uint8)


def empaquetar(recortes, tam):
    arr = np.zeros(len(recortes), dtype=dtype_recortes(tam))
    for i, (img, grupo, split, token) in enumerate(recortes):
        arr[i] = (img, GRUPOS.index(grupo), SPLITS.index(split), token.encode()[:32])
    return arr


# ---------------------------------------------------------------------------
# Datos sintéticos (misma estructura, para probar el sistema sin nuScenes)
# ---------------------------------------------------------------------------
def preparar_sintetico(n, tam, seed=0):
    rng = np.random.default_rng(seed)
    escenas = list(SPLIT_ESCENAS)
    filas, recortes = [], []
    medidas = {"vehiculo": (1.9, 4.6, 1.7), "peaton": (0.7, 0.7, 1.75), "otros": (0.5, 0.5, 1.0)}
    for i in range(n):
        escena = escenas[i % len(escenas)]
        split = SPLIT_ESCENAS[escena]
        grupo = rng.choice(GRUPOS, p=[0.6, 0.25, 0.15])
        ancho, largo, alto = (m * rng.uniform(0.8, 1.2) for m in medidas[grupo])
        distancia = float(rng.uniform(3, 60))
        visibilidad = int(rng.integers(1, 5))
        # Física aproximada: los puntos de lidar caen con el cuadrado de la distancia.
        esperado = 900 * ancho * alto / (distancia ** 2) * (0.4 + 0.15 * visibilidad)
        puntos_lidar = int(max(1, rng.lognormal(np.log(esperado + 1), 0.35)))
        token = hashlib.sha1(f"sint-{i}".encode()).hexdigest()[:32]
        filas.append({"id": token, "escena": escena, "split": split, "categoria": f"sintetico.{grupo}",
                      "grupo": grupo, "distancia": distancia, "ancho": ancho, "largo": largo, "alto": alto,
                      "visibilidad": visibilidad, "puntos_lidar": puntos_lidar,
                      "puntos_radar": int(rng.poisson(2 + 20 / distancia)),
                      "velocidad": float(abs(rng.normal(5 if grupo == "vehiculo" else 1, 2))),
                      "idx_recorte": i})
        recortes.append((imagen_sintetica(grupo, tam, rng), grupo, split, token))
    return pd.DataFrame(filas, columns=COLUMNAS), empaquetar(recortes, tam)


def imagen_sintetica(grupo, tam, rng):
    """Fondo con ruido + una figura según el grupo: rectángulo ancho (vehículo),
    rectángulo alto y delgado (peatón) o cuadrado pequeño (otros)."""
    img = rng.integers(40, 120, size=(tam, tam, 3)).astype(np.float32)
    color = rng.integers(130, 255, size=3)
    c = tam // 2 + rng.integers(-tam // 8, tam // 8 + 1, size=2)
    if grupo == "vehiculo":
        h, w = tam // 4, int(tam * 0.4)
    elif grupo == "peaton":
        h, w = int(tam * 0.4), tam // 10 + 1
    else:
        h = w = tam // 7 + 1
    img[max(0, c[0] - h):c[0] + h, max(0, c[1] - w):c[1] + w] = color
    img += rng.normal(0, 12, size=img.shape)
    return np.clip(img, 0, 255).astype(np.uint8)


# ---------------------------------------------------------------------------
def revisar_particion(df, recortes):
    print("\nObjetos por split y grupo (objetos.csv):")
    tabla = pd.crosstab(df["split"], df["grupo"]).reindex(index=list(SPLITS), columns=list(GRUPOS), fill_value=0)
    print(tabla.to_string())
    faltan = [(s, g) for s in SPLITS for g in GRUPOS if tabla.loc[s, g] == 0]
    cnt = {(SPLITS[s], GRUPOS[g]): 0 for s in range(3) for g in range(3)}
    for s, g in zip(recortes["split"], recortes["grupo"]):
        cnt[(SPLITS[s], GRUPOS[g])] += 1
    print(f"\nRecortes: {len(recortes)}  " + "  ".join(f"{k[0]}/{k[1]}={v}" for k, v in cnt.items()))
    faltan += [k for k, v in cnt.items() if v == 0]
    # Ninguna escena puede aparecer en dos splits.
    por_escena = df.groupby("escena")["split"].nunique()
    if (por_escena > 1).any():
        raise SystemExit("ERROR: hay escenas repartidas en varios splits")
    if faltan:
        raise SystemExit(f"ERROR: faltan grupos en algún split: {sorted(set(faltan))}")
    return tabla


def sha256(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def guardar(df, recortes, salida, data_version, origen):
    os.makedirs(salida, exist_ok=True)
    csv, npy = os.path.join(salida, "objetos.csv"), os.path.join(salida, "recortes.npy")
    df.to_csv(csv + ".tmp", index=False)
    os.replace(csv + ".tmp", csv)
    with open(npy + ".tmp", "wb") as f:
        np.save(f, recortes)
    os.replace(npy + ".tmp", npy)
    info = {"data_version": data_version, "origen": origen, "fecha": time.strftime("%Y-%m-%d %H:%M:%S"),
            "filas": int(len(df)), "recortes": int(len(recortes)),
            "por_split": {s: int((df["split"] == s).sum()) for s in SPLITS},
            "por_grupo": {g: int((df["grupo"] == g).sum()) for g in GRUPOS},
            "split_escenas": SPLIT_ESCENAS,
            "sha256": {"objetos.csv": sha256(csv), "recortes.npy": sha256(npy)}}
    with open(os.path.join(salida, "VERSION.json"), "w", encoding="utf-8") as f:
        json.dump(info, f, indent=2, ensure_ascii=False)
    print(f"\nlisto: {csv} ({len(df)} filas), {npy} ({len(recortes)} recortes), data_version={data_version}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nuscenes", default="/nuscenes", help="carpeta con v1.0-mini/ y samples/")
    ap.add_argument("--salida", default="/data")
    ap.add_argument("--tam", type=int, default=64, help="lado del recorte en píxeles")
    ap.add_argument("--sintetico", action="store_true", help="datos falsos con la misma estructura")
    ap.add_argument("--n", type=int, default=6000, help="objetos sintéticos")
    ap.add_argument("--data-version", default=None)
    args = ap.parse_args(argv)

    if args.sintetico:
        print(f"generando {args.n} objetos SINTÉTICOS (no usar para el reporte)")
        df, recortes = preparar_sintetico(args.n, args.tam)
        dv, origen = args.data_version or "sintetico-v1", "sintetico"
    else:
        if not os.path.isdir(os.path.join(args.nuscenes, "v1.0-mini")):
            sys.exit(f"no encuentro {args.nuscenes}/v1.0-mini (¿NUSCENES_DIR en .env?). "
                     "Para probar sin nuScenes: --sintetico")
        df, recortes = preparar_nuscenes(args.nuscenes, args.tam)
        dv, origen = args.data_version or "v1.0-mini", "nuscenes v1.0-mini"
    revisar_particion(df, recortes)
    guardar(df, recortes, args.salida, dv, origen)


if __name__ == "__main__":
    main()
