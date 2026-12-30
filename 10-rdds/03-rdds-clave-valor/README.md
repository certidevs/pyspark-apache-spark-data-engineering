# RDDs de clave-valor

Por qué reduceByKey mueve mucho menos que groupByKey en Spark, cómo calcular medias correctamente con aggregateByKey, cómo hacer joins y cogroup, y por qué mapValues conserva el reparto.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 10-rdds/03-rdds-clave-valor
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`shuffle_canales.py`](shuffle_canales.py) | reduceByKey frente a groupByKey y groupBy().agg() |
| [`medias_canal.py`](medias_canal.py) | El fallo de promediar medias con reduceByKey |
| [`joins_y_reparto.py`](joins_y_reparto.py) | Cruzar pares: join, leftOuterJoin, cogroup y el reparto con mapValues |
