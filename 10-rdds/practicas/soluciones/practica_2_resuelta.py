"""Solución de la práctica 2: persistir un RDD transformado."""

import sys
from pathlib import Path

from pyspark import StorageLevel

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(rdd):
    persistido = rdd.map(lambda valor: valor * 2).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        return persistido.count(), persistido.getNumPartitions(), persistido.getStorageLevel()
    finally:
        persistido.unpersist()


if __name__ == "__main__":
    ejecutar(transformar)
