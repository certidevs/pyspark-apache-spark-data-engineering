# PySpark Structured Streaming con Apache Kafka

Lee los pedidos de un topic de Kafka con Structured Streaming y guárdalos en una tabla Delta. Comprueba qué pasa al reanudar, con un mensaje roto y al cambiar startingOffsets.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/05-streaming-kafka
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

Necesitas Docker abierto. Al acabar, `docker compose down` para Kafka y conserva los mensajes; con `-v`, los borra.

| Fichero | Apartado del curso |
| --- | --- |
| [`enviar.py`](enviar.py) | Enviar los pedidos al topic |
| [`leer_kafka.py`](leer_kafka.py) | Leer el topic: el valor llega en binario |
| [`kafka_a_delta.py`](kafka_a_delta.py) | De Kafka a Delta sin perder ni repetir |
| [`roto.jsonl`](roto.jsonl) | Un mensaje roto, apartado |
