# Creación de RDDs

Qué es un RDD en PySpark, cómo compararlo con DataFrames, cómo crearlo con parallelize, textFile, binaryFiles y df.rdd, y por qué no existe en Spark Connect.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 10-rdds/01-creacion-rdds
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`comparar_canal.py`](comparar_canal.py) | El programa antiguo frente a DataFrames |
| [`planes_canal.py`](planes_canal.py) | Planes y serialización hacia Python |
| [`crear_rdds.py`](crear_rdds.py) | Crear RDDs: parallelize, textFile, binaryFiles y df.rdd |
| [`connect_rdd.py`](connect_rdd.py) | En Spark Connect no existe df.rdd |

Falla a propósito, porque la lección enseña ese error:

- `connect_rdd.py`: `PySparkNotImplementedError`, en Spark Connect no existe `df.rdd`
