from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-sesion")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.executor.memory", "2g")
    .config("spark.local.dir", "/tmp/brujula-spark-temp")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
spark.sql("create or replace temporary view por_canal as select 'Web' as canal, 1 as n")
spark.conf.set("spark.sql.shuffle.partitions", "4")
segunda = spark.newSession()
print("misma sesión:", segunda is spark)
print("mismo SparkContext:", segunda.sparkContext is spark.sparkContext)
vista_en_segunda = any(
    tabla.name == "por_canal" for tabla in segunda.catalog.listTables()
)
print("vista en segunda:", vista_en_segunda)
print("filas en primera:", spark.sql("select * from por_canal").count())
print("shuffle en primera:", spark.conf.get("spark.sql.shuffle.partitions"))
print("shuffle en segunda:", segunda.conf.get("spark.sql.shuffle.partitions"))
spark.stop()
