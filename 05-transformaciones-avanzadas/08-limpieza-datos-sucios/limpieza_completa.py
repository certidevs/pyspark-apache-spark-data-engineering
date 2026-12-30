from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("limpieza-completa")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
productos = spark.read.csv(
    "datos/productos.csv",
    header=True,
    schema=(
        "producto_id INT, producto STRING, categoria_cat STRING, "
        "precio_cat DECIMAL(10,2), coste_cat DECIMAL(10,2)"
    ),
)

fecha_raw = F.col("`Fecha `")
imp_raw = F.col("`Importe (EUR)`")
normalizado = (
    exp.dropDuplicates()
    .select(
        F.col("`Nº Pedido`").cast("int").alias("pedido_id"),
        F.coalesce(
            F.try_to_date(fecha_raw, "dd/MM/yyyy"),
            F.try_to_date(fecha_raw, "yyyy-MM-dd"),
        ).alias("fecha"),
        F.initcap(F.trim("Ciudad")).alias("ciudad"),
        F.col("canal"),
        F.nullif(F.col("Categoría"), F.lit("N/D")).alias("categoria_raw"),
        F.col("Producto").alias("producto"),
        F.col("`Uds.`").alias("unidades_raw"),
        F.col("`Uds.`").try_cast("int").alias("unidades"),
        F.regexp_replace(F.regexp_replace(imp_raw, r"\s*€", ""), ",", ".")
        .try_cast("decimal(10,2)")
        .alias("importe"),
    )
    .join(productos.select("producto", "categoria_cat"), "producto", "left")
    .withColumn("categoria", F.coalesce("categoria_raw", "categoria_cat"))
    .drop("categoria_raw", "categoria_cat")
    .dropDuplicates(["pedido_id", "producto"])
)

con_motivo = normalizado.withColumn(
    "motivo",
    F.when(F.col("unidades").isNull(), "unidades no numéricas")
    .when(F.col("unidades") <= 0, "unidades <= 0")
    .when(F.col("unidades") > 100, "unidades sospechosas (>100)"),
)
validas = con_motivo.filter(F.col("motivo").isNull()).drop("motivo", "unidades_raw")
apartadas = con_motivo.filter(F.col("motivo").isNotNull()).select(
    "pedido_id", "producto", "unidades_raw", "motivo"
)

print("Nulos fecha:", normalizado.filter(F.col("fecha").isNull()).count())
print("Nulos ciudad en validas:", validas.filter(F.col("ciudad").isNull()).count())
print("Nulos importe:", normalizado.filter(F.col("importe").isNull()).count())
print("Nulos categoria:", normalizado.filter(F.col("categoria").isNull()).count())
apartadas.select("pedido_id", "unidades_raw", "motivo").orderBy("pedido_id").show(truncate=False)
n_val = validas.count()
n_apt = apartadas.count()
print(f"Validas: {n_val} | Apartadas: {n_apt} | Suma: {n_val + n_apt}")
assert n_val + n_apt == normalizado.count(), "Hay filas que no están ni en validas ni en apartadas."
spark.stop()
