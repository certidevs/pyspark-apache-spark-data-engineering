from pathlib import Path

from pyspark.sql import SparkSession

AQUI = Path(__file__).resolve().parent
spark = (
    SparkSession.builder.appName("iceberg-dia")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.brujula", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.brujula.type", "hadoop")
    .config("spark.sql.catalog.brujula.warehouse", str(AQUI / "almacen"))
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.driver.memory", "3g")
    .config("spark.executor.memory", "3g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
pedidos = spark.read.csv(str(AQUI.parent / "datos/pedidos.csv"), header=True,
                         schema="pedido_id int, cliente_id int, fecha timestamp, canal string, estado string",
                         timestampFormat="yyyy-MM-dd HH:mm")
pedidos.createOrReplaceTempView("pedidos_csv")
spark.sql("CREATE OR REPLACE TABLE brujula.tienda.pedidos_dia USING iceberg "
          "PARTITIONED BY (day(fecha)) AS SELECT * FROM pedidos_csv")
print("Pedidos:", spark.sql("SELECT count(*) AS n FROM brujula.tienda.pedidos_dia").first()["n"])
print("Ficheros con partición mensual:", spark.sql(
    "SELECT count(*) AS n FROM brujula.tienda.pedidos.files").first()["n"])
print("Ficheros con partición diaria:", spark.sql(
    "SELECT count(*) AS n FROM brujula.tienda.pedidos_dia.files").first()["n"])
spark.sql("CALL brujula.system.rewrite_data_files(table => 'brujula.tienda.pedidos_dia')")
print("Ficheros tras compactar la tabla diaria:", spark.sql(
    "SELECT count(*) AS n FROM brujula.tienda.pedidos_dia.files").first()["n"])
spark.stop()
