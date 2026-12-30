# Chuleta de Structured Streaming

## Un flujo completo

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("chuleta-streaming").master("local[2]").getOrCreate()

avisos = spark.readStream.schema(
    "evento_id string, pedido_id int, canal string, fecha timestamp, total decimal(10,2)"
).json("datos/flujo/pedidos")

por_hora = (
    avisos.withWatermark("fecha", "1 hour")                 # antes de agrupar y con la misma columna
    .groupBy(F.window("fecha", "1 hour"), "canal")
    .agg(F.sum("total").alias("total"))
)
consulta = (
    por_hora.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "salida/chuleta_ventas_hora")
    .option("checkpointLocation", "checkpoint/chuleta_ventas_hora")   # uno por consulta
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()
spark.read.parquet("salida/chuleta_ventas_hora").show(3, truncate=False)
```

## Modo de salida

| Modo | Escribe | Cuándo |
|---|---|---|
| `append` | Filas que ya no van a cambiar | Sin agregación, o con ventana y watermark |
| `update` | Las que han cambiado en el lote | Un destino que actualiza por clave |
| `complete` | El resultado entero cada vez | Agregaciones pequeñas |

Los ficheros solo admiten `append`. Para actualizar por clave en Delta, `foreachBatch` con `MERGE`.

## Cada cuánto

| Trigger | Qué hace |
|---|---|
| Ninguno | Un lote en cuanto termina el anterior |
| `processingTime="10 seconds"` | Uno cada diez segundos |
| `availableNow=True` | Lo que haya pendiente, y termina. Es el de los procesos programados |

`maxFilesPerTrigger` limita cuántos ficheros entran en cada lote.

## Datos que llegan tarde

- El watermark es la hora más reciente que ha visto el flujo menos el margen que das.
- Con más margen se pierden menos datos, pero el resultado tarda más en salir.
- Los repetidos: `dropDuplicatesWithinWatermark(["evento_id"])`.
- Un `join` entre dos flujos necesita watermark en los dos y una condición de tiempo. Sin ella, el estado crece sin parar.

## Kafka

```python
crudo = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "pedidos")
    .option("startingOffsets", "earliest")
)
pedido = F.from_json(F.col("value").cast("string"), "pedido_id int, canal string")   # value llega en binario
```

`startingOffsets` solo cuenta la primera vez. Después manda el checkpoint.

## Qué cambios admite el mismo checkpoint

| Cambio | ¿Sirve el checkpoint? |
|---|---|
| Un filtro nuevo | Sí, pero lo ya contado no se vuelve a filtrar |
| `spark.sql.shuffle.partitions` | No da error, y sigue el número con el que empezó |
| Otra clave en el `groupBy` | No: checkpoint nuevo |

Dos programas no pueden compartir un checkpoint: uno de los dos se para.

## Vigilarlo

- `consulta.lastProgress` da filas, tiempos y watermark del último lote.
- `StreamingQueryListener` avisa de cada lote, y también si el flujo se detiene.
- Si un lote tarda más que el intervalo, el flujo se retrasa cada vez más.

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| Pide un esquema al leer ficheros | Escríbelo: `readStream` no lo adivina |
| `STREAMING_OUTPUT_MODE` | Ese destino o esa agregación no admite el modo que has puesto |
| Ficheros leídos a medias | Cópialos a otra carpeta del mismo disco y muévelos cuando estén enteros |
| `ConcurrentModificationException` | Hay otro programa con el mismo checkpoint |
| El estado no deja de crecer | Falta el watermark, o en `transformWithState` falta borrar |
