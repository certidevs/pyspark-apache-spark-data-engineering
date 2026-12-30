"""Solución de la práctica 1: total de importes por canal con RDD."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def transformar(rdd):
    return (
        rdd.map(lambda fila: (fila[1], fila[2]))
        .reduceByKey(lambda a, b: a + b)
        .sortByKey()
        .collect()
    )


if __name__ == "__main__":
    ejecutar(transformar)
