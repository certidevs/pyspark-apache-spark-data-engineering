"""Solución de la práctica 1: join con una tabla pequeña difundida."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def transformar(pedidos, productos):
    return (
        pedidos.join(F.broadcast(productos), "producto_id")
        .select("pedido_id", "nombre", "unidades")
        .orderBy("pedido_id")
    )


if __name__ == "__main__":
    ejecutar(transformar)
