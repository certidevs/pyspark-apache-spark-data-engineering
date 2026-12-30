from datetime import date
from decimal import Decimal

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual

from limpieza import limpiar_exportacion


ESQUEMA_ENTRADA = (
    "`Nº Pedido` string, `Fecha ` string, Ciudad string, canal string, "
    "`Categoría` string, Producto string, `Uds.` string, `Importe (EUR)` string"
)


def entrada(spark):
    filas = [
        ("50001", "01/02/2025", " MADRID ", "Web", "Montaña", "Mapa", "2", "10000,00 €"),
        ("50001", "01/02/2025", " MADRID ", "Web", "Montaña", "Mapa", "2", "10000,00 €"),
        ("50002", "2025-02-02", "Girona", "App", "N/D", "Botiquín", "1", "18,90 €"),
        ("50003", "03/02/2025", None, "Tienda", "Montaña", "Mapa", "dos", "10,00 €"),
        ("50004", "04/02/2025", "Bilbao", "Web", "Montaña", "Mapa", "-1", "5,00 €"),
    ]
    return spark.createDataFrame(filas, ESQUEMA_ENTRADA)


def productos(spark):
    return spark.createDataFrame(
        [("Mapa", "Montaña"), ("Botiquín", "Accesorios")],
        "producto string, categoria_cat string",
    )


def test_limpieza_con_casos_limite(spark):
    resultado = limpiar_exportacion(entrada(spark), productos(spark))
    esperado = spark.createDataFrame(
        [
            (50001, date(2025, 2, 1), "Madrid", "Web", "Montaña", "Mapa", "2", 2,
             Decimal("10000.00"), None),
            (50002, date(2025, 2, 2), "Girona", "App", "Accesorios", "Botiquín", "1", 1,
             Decimal("18.90"), None),
            (50003, date(2025, 2, 3), None, "Tienda", "Montaña", "Mapa", "dos", None,
             Decimal("10.00"), "unidades no numéricas"),
            (50004, date(2025, 2, 4), "Bilbao", "Web", "Montaña", "Mapa", "-1", -1,
             Decimal("5.00"), "unidades <= 0"),
        ],
        "pedido_id int, fecha date, ciudad string, canal string, categoria string, "
        "producto string, unidades_raw string, unidades int, importe decimal(10,2), "
        "motivo string",
    )
    assertDataFrameEqual(resultado, esperado, checkRowOrder=False)


def test_esquema_no_permite_cambiar_nulos(spark):
    resultado = limpiar_exportacion(entrada(spark), productos(spark))
    assertSchemaEqual(
        resultado.schema,
        StructType([
            StructField("pedido_id", IntegerType(), True),
            StructField("fecha", DateType(), True),
            StructField("ciudad", StringType(), True),
            StructField("canal", StringType(), True),
            StructField("categoria", StringType(), True),
            StructField("producto", StringType(), True),
            StructField("unidades_raw", StringType(), True),
            StructField("unidades", IntegerType(), True),
            StructField("importe", DecimalType(10, 2), True),
            StructField("motivo", StringType(), True),
        ]),
        ignoreNullable=False,
    )
