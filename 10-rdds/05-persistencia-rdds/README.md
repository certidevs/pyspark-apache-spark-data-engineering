# Persistencia y caché de RDDs

Qué nivel usa realmente RDD.cache() frente a DataFrames, por qué en Python no existen niveles _SER, qué pasa cuando no cabe en memoria y por qué cambiar de nivel falla sin unpersist().

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 10-rdds/05-persistencia-rdds
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`niveles_y_error.py`](niveles_y_error.py) | Qué hace RDD.cache() frente a DataFrame.cache() |
| [`reuso_acumulador.py`](reuso_acumulador.py) | Tres acciones con y sin caché |
| [`poca_memoria.py`](poca_memoria.py) | Cuando no cabe en memoria: MEMORY_ONLY frente a MEMORY_AND_DISK |
| [`grafo_iterativo.py`](grafo_iterativo.py) | Algoritmos iterativos y cuándo guardar en tabla |
