"""Pipeline CNN (red convolucional) en PyTorch, solo CPU.

Tarea: clasificar el recorte de un objeto (recortes.npy) en su grupo:
vehículo, peatón u otros. Métricas: exactitud y matriz de confusión.

Config:
  filtros     filtros de la primera capa; se duplican en cada capa (por defecto 16)
  capas_conv  número de bloques Conv3x3 -> ReLU -> MaxPool (por defecto 2)
  lr          tasa de aprendizaje de Adam (por defecto 0.001)
  img         tamaño de la imagen: 64 (original) o 32 (reducida) (por defecto 64)
  epochs      (por defecto 10)
  batch_size  (por defecto 64)
  aumentar    volteo horizontal al azar (con generador sembrado) (por defecto false)
  pesos_clase pesar la pérdida por el inverso de la frecuencia de cada clase (por defecto false)

Checkpoint en cada época, igual que mlp.py.
"""
import os

import numpy as np
import torch
from torch import nn
from torch.utils.data import DataLoader, TensorDataset

from pipelines.datos import GRUPOS, cargar_recortes, validar_config
from common import servicio_datos as sd
from pipelines.utils import load_checkpoint, save_checkpoint

POR_DEFECTO = {"filtros": 16, "capas_conv": 2, "lr": 0.001, "img": 64, "epochs": 10,
               "batch_size": 64, "aumentar": False, "pesos_clase": False}


class Red(nn.Module):
    def __init__(self, filtros, capas_conv, n_clases=3):
        super().__init__()
        if filtros < 1 or capas_conv < 1:
            raise ValueError("filtros y capas_conv deben ser >= 1")
        capas, c_in, c = [], 3, filtros
        for _ in range(capas_conv):
            capas += [nn.Conv2d(c_in, c, kernel_size=3, padding=1), nn.ReLU(), nn.MaxPool2d(2)]
            c_in, c = c, c * 2
        self.features = nn.Sequential(*capas)
        self.pool = nn.AdaptiveAvgPool2d(1)
        self.fc = nn.Linear(c_in, n_clases)

    def forward(self, x):
        return self.fc(self.pool(self.features(x)).flatten(1))


def run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress):
    cfg = validar_config(config, POR_DEFECTO, "cnn")
    epochs, lr, bs, img = int(cfg["epochs"]), float(cfg["lr"]), int(cfg["batch_size"]), int(cfg["img"])
    if epochs < 1 or lr <= 0 or bs < 1:
        raise ValueError("epochs, lr y batch_size deben ser positivos")
    if 2 ** int(cfg["capas_conv"]) > img:
        raise ValueError("demasiadas capas_conv para ese tamaño de imagen")

    datos, media, desv = cargar_recortes(data_dir, img)
    media_t = torch.tensor(media).view(1, 3, 1, 1)
    desv_t = torch.tensor(desv).view(1, 3, 1, 1)

    def a_tensor(imgs):      # N,H,W,3 uint8 -> N,3,H,W uint8 (se normaliza por lote)
        return torch.from_numpy(imgs).permute(0, 3, 1, 2).contiguous()

    def normalizar(xb):
        return (xb.float().div_(255.0) - media_t) / desv_t

    X_tr, y_tr = datos["train"]
    ds = TensorDataset(a_tensor(X_tr), torch.from_numpy(y_tr))
    red = Red(int(cfg["filtros"]), int(cfg["capas_conv"]), len(GRUPOS))
    opt = torch.optim.Adam(red.parameters(), lr=lr)
    pesos = None
    if cfg["pesos_clase"]:
        frec = np.bincount(y_tr, minlength=len(GRUPOS)).astype(np.float64)
        pesos = torch.tensor(frec.sum() / (len(GRUPOS) * np.maximum(frec, 1)), dtype=torch.float32)
    perdida = nn.CrossEntropyLoss(weight=pesos)

    inicio = 0
    sd.traer_checkpoint(checkpoint_dir)       # por si otra computadora avanzó más
    ckpt = load_checkpoint(checkpoint_dir)
    if ckpt is not None:
        try:
            red.load_state_dict(ckpt["model"])
            opt.load_state_dict(ckpt["optim"])
            torch.set_rng_state(ckpt["rng"])
            inicio = int(ckpt["epoch"])
            print(f"reanudando desde la época {inicio}", flush=True)
        except (KeyError, RuntimeError, ValueError) as exc:
            print(f"checkpoint incompatible ({exc}); se empieza desde 0", flush=True)
            inicio = 0

    for epoca in range(inicio, epochs):
        g = torch.Generator().manual_seed(int(seed) * 1000 + epoca)
        g_aum = torch.Generator().manual_seed(int(seed) * 1000 + epoca + 500_000)
        loader = DataLoader(ds, batch_size=bs, shuffle=True, generator=g, num_workers=0)
        red.train()
        total = 0.0
        for xb, yb in loader:
            xb = normalizar(xb)
            if cfg["aumentar"]:
                voltear = torch.rand(len(xb), generator=g_aum) < 0.5
                xb[voltear] = xb[voltear].flip(-1)
            opt.zero_grad()
            loss = perdida(red(xb), yb)
            loss.backward()
            opt.step()
            total += loss.item() * len(xb)
        loss_epoca = total / len(ds)
        save_checkpoint(checkpoint_dir, {"epoch": epoca + 1, "model": red.state_dict(),
                                         "optim": opt.state_dict(), "rng": torch.get_rng_state()})
        sd.subir_checkpoint(checkpoint_dir, epoca + 1)   # copia en la base de datos central
        report_progress(epoca + 1, epochs, loss_epoca)

    red.eval()

    def predecir(X):
        salida = []
        with torch.no_grad():
            for i in range(0, len(X), 256):
                salida.append(red(normalizar(a_tensor(X[i:i + 256]))).argmax(1).numpy())
        return np.concatenate(salida)

    X_val, y_val = datos["val"]
    X_te, y_te = datos["test"]
    p_val, p_te = predecir(X_val), predecir(X_te)
    k = len(GRUPOS)
    confusion = np.zeros((k, k), dtype=int)          # filas = real, columnas = predicho
    for real, pred in zip(y_te, p_te):
        confusion[real, pred] += 1
    por_clase = {GRUPOS[i]: (float(confusion[i, i] / confusion[i].sum()) if confusion[i].sum() else None)
                 for i in range(k)}
    metricas = {"accuracy": float((p_te == y_te).mean()), "accuracy_val": float((p_val == y_val).mean()),
                "confusion_matrix": confusion.tolist(), "clases": GRUPOS,
                "exactitud_por_clase": por_clase, "n_test": int(len(y_te)), "epochs": epochs}

    torch.save({"estado": red.state_dict(), "config": cfg, "media": media.tolist(), "desv": desv.tolist(),
                "clases": GRUPOS}, os.path.join(out_dir, "model.pt"))
    sd.guardar_resultado(checkpoint_dir, metricas, out_dir)   # resultado en la base central
    return metricas
