from pyspark.sql import SparkSession

try:
    spark = (
        SparkSession.builder.appName("iceberg-en-43")
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.brujula", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.brujula.type", "hadoop")
        .config("spark.sql.catalog.brujula.warehouse", "iceberg_43")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    print("Spark:", spark.version)
    spark.sql("CREATE TABLE IF NOT EXISTS brujula.tienda.prueba USING iceberg AS SELECT 1 AS id")
    print("La tabla se creó sin error")
except Exception as exc:
    print("Falla con Spark 4.3:", type(exc).__name__)
    print(" ", next((x for x in str(exc).splitlines()
                     if "IncompatibleClassChange" in x), str(exc).splitlines()[0])[:140])
