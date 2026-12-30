import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, Observation, SparkSession
from pyspark.sql import functions as F

TABLAS = Path("tablas")
ESPERA = str(TABLAS / "espera")
APARTADAS = str(TABLAS / "apartadas")
PUBLICADA = str(TABLAS / "publicadas")
DIA = "2025-12-29"
COLUMNAS = [
    "pedido_id", "fecha", "ciudad", "canal", "categoria", "producto",
    "unidades", "precio", "descuento", "importe",
]


def crear_sesion():
    return configure_spark_with_delta_pip(
        SparkSession.builder.appName("calidad-brujula")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()


def leer_exportacion(spark: SparkSession) -> DataFrame:
    return spark.read.csv(
        "datos/exportacion_pedidos.csv", header=True, sep=";"
    ).toDF(*COLUMNAS)


def fecha_texto():
    return F.coalesce(
        F.try_to_date(F.col("fecha"), "dd/MM/yyyy"),
        F.try_to_date(F.col("fecha"), "yyyy-MM-dd"),
    )


def dia_bueno(crudo: DataFrame) -> DataFrame:
    return crudo.filter(fecha_texto() == F.lit(DIA))


def dia_malo(crudo: DataFrame) -> DataFrame:
    return (
        dia_bueno(crudo)
        .orderBy(
            F.col("ciudad").asc_nulls_first(), F.col("pedido_id"), F.col("producto")
        )
        .limit(4)
        .withColumn(
            "unidades",
            F.when(F.col("producto") == "Chaqueta Posets", F.lit("dos"))
            .otherwise(F.col("unidades")),
        )
    )


def limpiar(crudo: DataFrame) -> DataFrame:
    importe = F.regexp_replace(F.col("importe"), r"[^0-9,-]", "")
    return (
        crudo.select(
            F.col("pedido_id").try_cast("int").alias("pedido_id"),
            fecha_texto().alias("fecha"),
            F.initcap(F.trim(F.col("ciudad"))).alias("ciudad"),
            F.trim(F.col("canal")).alias("canal"),
            F.col("categoria"),
            F.trim(F.col("producto")).alias("producto"),
            F.col("unidades").alias("unidades_raw"),
            F.col("unidades").try_cast("int").alias("unidades"),
            F.col("precio").try_cast("decimal(10,2)").alias("precio"),
            F.col("descuento").try_cast("decimal(4,2)").alias("descuento"),
            F.regexp_replace(importe, ",", ".")
            .try_cast("decimal(10,2)")
            .alias("importe"),
        )
        .distinct()
        .withColumn(
            "motivo",
            F.when(F.col("fecha").isNull(), "fecha ilegible")
            .when(F.col("importe").isNull(), "importe ilegible")
            .when(
                F.col("unidades").isNull()
                | ~F.col("unidades").between(1, 100),
                "unidades no válidas",
            ),
        )
    )


def escribir(df: DataFrame, ruta: str) -> None:
    df.write.format("delta").mode("overwrite").save(ruta)


def preparar_ayer(spark: SparkSession, crudo: DataFrame) -> int:
    lineas = (
        limpiar(dia_bueno(crudo)).filter(F.col("motivo").isNull()).drop("motivo")
    )
    escribir(lineas, PUBLICADA)
    totales = lineas.agg(F.count("*"), F.sum("importe")).first()
    print(f"Publicada ayer: {totales[0]} filas, {totales[1]} €")
    return 0


def aviso(cantidad: int, singular: str, plural: str) -> None:
    print(f"AVISO: {cantidad} {singular if cantidad == 1 else plural}")


def cargar(spark: SparkSession, crudo: DataFrame, malo: bool) -> int:
    lineas = limpiar(dia_malo(crudo) if malo else dia_bueno(crudo))
    observacion = Observation("calidad-diaria")
    medido = lineas.observe(
        observacion,
        F.count("*").alias("filas"),
        F.sum(F.when(F.col("motivo").isNull(), 1).otherwise(0)).alias("validas"),
        F.sum(F.when(F.col("motivo").isNotNull(), 1).otherwise(0)).alias("apartadas"),
        F.sum(F.when(F.col("ciudad").isNull(), 1).otherwise(0)).alias("nulos_ciudad"),
        F.sum(
            F.when(F.col("motivo").isNull(), F.col("importe")).otherwise(F.lit(0))
        ).alias("total_euros"),
    )
    escribir(medido, ESPERA)
    metricas = observacion.get
    for nombre in ["filas", "validas", "apartadas", "nulos_ciudad", "total_euros"]:
        print(f"{nombre}: {metricas[nombre]}")

    apartadas = lineas.filter(F.col("motivo").isNotNull())
    escribir(apartadas, APARTADAS)
    if metricas["apartadas"]:
        aviso(metricas["apartadas"], "fila apartada", "filas apartadas")
    if metricas["nulos_ciudad"]:
        aviso(metricas["nulos_ciudad"], "fila sin ciudad", "filas sin ciudad")

    anterior = spark.read.format("delta").load(PUBLICADA).count()
    if metricas["validas"] < anterior / 2:
        print(
            f"PARADA: solo {metricas['validas']} válidas frente a "
            f"{anterior} de la carga anterior"
        )
        return 1

    validas = lineas.filter(F.col("motivo").isNull()).drop("motivo")
    escribir(validas, PUBLICADA)
    print(f"PUBLICADA: {metricas['validas']} filas")
    return 0


def comprobar_despues_de_publicar(spark: SparkSession, crudo: DataFrame) -> int:
    anterior = spark.read.format("delta").load(PUBLICADA).count()
    validas = (
        limpiar(dia_malo(crudo)).filter(F.col("motivo").isNull()).drop("motivo")
    )
    escribir(validas, PUBLICADA)
    totales = spark.read.format("delta").load(PUBLICADA).agg(
        F.count("*"), F.sum("importe")
    ).first()
    print(
        f"PARADA DEMASIADO TARDE: {totales[0]} válidas frente a "
        f"{anterior} de la carga anterior"
    )
    print(f"Lectura de quien pregunta: {totales[0]} filas, {totales[1]} €")
    return 1


def leer_publicada(spark: SparkSession) -> int:
    totales = spark.read.format("delta").load(PUBLICADA).agg(
        F.count("*"), F.sum("importe")
    ).first()
    print(f"Lectura de quien pregunta: {totales[0]} filas, {totales[1]} €")
    return 0


def main() -> int:
    modo = sys.argv[1] if len(sys.argv) > 1 else "buena"
    spark = crear_sesion()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        crudo = leer_exportacion(spark)
        if modo == "ayer":
            return preparar_ayer(spark, crudo)
        if modo == "mala":
            return cargar(spark, crudo, malo=True)
        if modo == "error":
            return comprobar_despues_de_publicar(spark, crudo)
        if modo == "leer":
            return leer_publicada(spark)
        return cargar(spark, crudo, malo=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
