from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler

spark = SparkSession.builder.appName("pca").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")
pedidos = spark.read.schema(
    "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
).option("header", True).csv("datos/pedidos.csv")

historial = ventas.join(pedidos.select("pedido_id", "cliente_id"), "pedido_id")
rfm = historial.groupBy("cliente_id").agg(
    F.datediff(F.lit("2026-01-01"), F.max("fecha")).alias("recencia"),
    F.countDistinct("pedido_id").alias("frecuencia"),
    F.sum("importe").alias("importe"),
)

def primera_componente(con_media):
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=["recencia", "frecuencia", "importe"],
                        outputCol="features"),
        StandardScaler(inputCol="features", outputCol="features_escaladas",
                       withMean=con_media, withStd=True),
        PCA(k=1, inputCol="features_escaladas", outputCol="pc1"),
    ])
    modelo = pipeline.fit(rfm)
    pca = modelo.stages[-1]
    print(f"withMean={con_media}: varianza explicada {pca.explainedVariance[0]:.4f}")
    print("  componente:", [round(float(x), 3)
                            for x in pca.pc.toArray().ravel()])
    print("  primeras pc1:", modelo.transform(rfm.orderBy("cliente_id"))
          .select("pc1").limit(3).collect())

primera_componente(True)
primera_componente(False)
