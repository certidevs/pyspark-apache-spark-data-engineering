"""Pruebas del esqueleto de aplicación."""

from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from app import leer, limpiar


@pytest.fixture(scope="module")
def spark():
    sesion = (
        SparkSession.builder.master("local[2]")
        .appName("pruebas-esqueleto")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    sesion.sparkContext.setLogLevel("ERROR")
    yield sesion
    sesion.stop()


def test_convierte_los_tipos_y_descarta_lo_que_no_vale(spark) -> None:
    df = spark.createDataFrame(
        [("1", "01/02/2025", " Web ", "10,50 €"), ("2", "2025-02-03", "App", "7.25"), ("3", "fecha mala", "App", "5"), ("4", "01/02/2025", "App", "N/D")],
        "pedido_id string, fecha string, canal string, importe string",
    )
    filas = [tuple(fila) for fila in limpiar(df).orderBy("pedido_id").collect()]
    assert filas == [(1, date(2025, 2, 1), "Web", Decimal("10.50")), (2, date(2025, 2, 3), "App", Decimal("7.25"))]


def test_lee_las_columnas_por_su_nombre_aunque_haya_mas(spark, tmp_path) -> None:
    entrada = tmp_path / "ventas.csv"
    entrada.write_text("fecha,ciudad,pedido_id,importe,canal\n2025-02-03,Madrid,2,7.25,App\n", encoding="utf-8")
    assert leer(spark, str(entrada)).first().asDict() == {"pedido_id": "2", "fecha": "2025-02-03", "canal": "App", "importe": "7.25"}


def test_dice_que_columnas_faltan(spark, tmp_path) -> None:
    entrada = tmp_path / "ventas.csv"
    entrada.write_text("pedido_id,fecha\n1,2025-02-03\n", encoding="utf-8")
    with pytest.raises(ValueError, match="canal, importe"):
        leer(spark, str(entrada))
