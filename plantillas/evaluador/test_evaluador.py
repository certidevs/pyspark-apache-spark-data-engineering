"""Pruebas del evaluador con datos locales."""

import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))
from evaluador import evaluar  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    sesion = (
        SparkSession.builder.master("local[2]")
        .appName("pruebas-evaluador")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    sesion.sparkContext.setLogLevel("ERROR")
    yield sesion
    sesion.stop()


def test_calcula_metricas_y_escribe_informe(spark, tmp_path) -> None:
    df = spark.createDataFrame(
        [(1.0, 1.5), (2.0, 2.5), (3.0, 2.0)], "real double, prediction double"
    )
    destino = tmp_path / "informe.json"
    informe = evaluar(df, destino)
    assert informe["filas"] == 3
    assert informe["rmse"] == pytest.approx(0.7071)
    assert informe["mae"] == pytest.approx(0.6667)
    assert json.loads(destino.read_text(encoding="utf-8")) == informe
