# 8. Structured Streaming

- [Introducción a Structured Streaming](01-introduccion-streaming/): Lee avisos de pedidos que llegan en ficheros con Structured Streaming, actualiza un recuento por lotes y reanuda el flujo con su checkpoint.
- [readStream: lectura de streams en PySpark](02-readstream/): Lee una carpeta de ficheros como un flujo con readStream. Escribe el esquema, reparte los ficheros en lotes y evita los ficheros que aún se están copiando.
- [writeStream: escritura de streams y output modes](03-writestream/): Escribe un flujo con writeStream en PySpark. Elige el modo de salida y el trigger, guarda el resultado en una tabla Delta y fusiona cada lote por clave con foreachBatch.
- [Watermarks y ventanas temporales en Structured Streaming](04-watermarks-ventanas/): Fija un watermark con withWatermark y decide cuánto retraso admite. Compara ventanas de una hora, deslizantes y de sesión, y lee qué descarta Spark y qué espera en la tabla.
- [PySpark Structured Streaming con Apache Kafka](05-streaming-kafka/): Lee los pedidos de un topic de Kafka con Structured Streaming y guárdalos en una tabla Delta. Comprueba qué pasa al reanudar, con un mensaje roto y al cambiar startingOffsets.
- [Joins entre flujos y eventos repetidos](06-joins-entre-flujos/): Quita los pedidos repetidos con dropDuplicatesWithinWatermark y cruza pedidos con pagos con un join externo entre dos flujos. Con watermark y condición de tiempo, cuenta los pedidos sin pago en una hora.
- [Operar un flujo: reinicios, cambios y vigilancia](07-operar-streaming/): Vigila un flujo con un StreamingQueryListener y lastProgress, mátalo a media escritura y comprueba la tabla al reiniciarlo. Mira qué cambios admite el mismo checkpoint.
- [Estado propio con transformWithState](08-estado-transformwithstate/): Un StatefulProcessor guarda cada pedido, pone un temporizador a 60 minutos y avisa si el pago no llega. Exige RocksDB, se prueba con TwsTester y se mira con el lector statestore.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): leer un lote de ficheros con availableNow; ventanas de un flujo con watermark.
