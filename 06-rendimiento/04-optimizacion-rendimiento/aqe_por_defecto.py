from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("aqe-por-defecto")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

for clave in [
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
    "spark.sql.shuffle.partitions",
    "spark.sql.autoBroadcastJoinThreshold",
]:
    print(f"{clave}: {spark.conf.get(clave)}")

for clave in ["spark.sql.shuffle.partitions", "spark.executor.memory"]:
    print(f"¿Se puede cambiar {clave}? {spark.conf.isModifiable(clave)}")
spark.stop()
