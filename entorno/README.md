# Lo que comparten las lecciones

`preparar.py` copia estos tres ficheros a `brujula-spark`. Las órdenes se ejecutan allí.

| Fichero | Para qué sirve | Cómo se usa |
| --- | --- | --- |
| [`comprobar.py`](comprobar.py) | Comprueba Java, Spark, los datos y una tabla Delta | `uv run comprobar.py` |
| [`compose.yaml`](compose.yaml) | Kafka en tu equipo, para la [lección de Kafka](../08-streaming/05-streaming-kafka/) | `docker compose up -d --wait` |
| [`almacen.py`](almacen.py) | La API de existencias, para la [lección de la fuente de datos](../07-tablas-abiertas/05-fuente-datos-python/) | `uv run almacen.py` |

Kafka se para con `docker compose down`, que conserva los mensajes, o con `docker compose down -v`, que los borra. La API se para con `Ctrl+C`. Con `uv run almacen.py --averia` falla dos veces antes de contestar.
