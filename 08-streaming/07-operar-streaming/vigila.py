import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

INTERVALO_SEGUNDOS = 1

spark = (
    SparkSession.builder.appName("vigila")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
esquema = (
    "evento_id STRING, pedido_id INT, cliente_id INT, "
    "fecha TIMESTAMP, canal STRING, total DECIMAL(10,2)"
)


class Vigilante(StreamingQueryListener):
    def onQueryStarted(self, evento):
        print("Flujo arrancado:", evento.id, flush=True)

    def onQueryProgress(self, evento):
        p = evento.progress
        ms = p["durationMs"]["triggerExecution"]
        tiempos = p["eventTime"]
        if tiempos["watermark"].startswith("1970"):
            retraso = "sin watermark todavía"
        else:
            diferencia = datetime.fromisoformat(tiempos["max"])
            diferencia -= datetime.fromisoformat(tiempos["watermark"])
            horas = diferencia.total_seconds() / 3600
            retraso = f"retraso {horas:.1f} h".replace(".", ",")
        filas = p["numInputRows"]
        print(f"Lote {p['batchId']}: {filas} filas, {ms} ms, {retraso}", flush=True)
        if ms > INTERVALO_SEGUNDOS * 1000:
            print("  AVISO: el lote tarda más que el intervalo", flush=True)

    def onQueryTerminated(self, evento):
        print("Flujo parado:", evento.exception or "sin error", flush=True)


spark.streams.addListener(Vigilante())
pedidos = (
    spark.readStream.schema(esquema)
    .json("entrada")
    .withWatermark("fecha", "4 hours")
)
consulta = (
    pedidos.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "tabla")
    .option("checkpointLocation", "checkpoint/vigila")
    .trigger(processingTime=f"{INTERVALO_SEGUNDOS} seconds")
    .start()
)
while consulta.isActive:
    time.sleep(10)
    if consulta.lastProgress:
        ultimo = consulta.lastProgress["batchId"]
        estado = consulta.status["message"]
        print("Sigue vivo, el último lote es", ultimo, "-", estado, flush=True)
consulta.awaitTermination()
