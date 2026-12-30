# Variables broadcast y accumulators

Une tres millones de filas con un catálogo de 36 productos sin repartir la tabla grande, fuerza un broadcast que no cabe y cuenta filas sin fiarte del accumulator.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 06-rendimiento/02-broadcast-accumulators
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`planes.py`](planes.py) | El catálogo viaja y la tabla grande se queda |
| [`broadcast_join.py`](broadcast_join.py) | El catálogo viaja y la tabla grande se queda |
| [`broadcast_umbral.py`](broadcast_umbral.py) | Cuándo lo hace Spark por su cuenta |
| [`broadcast_no_cabe.py`](broadcast_no_cabe.py) | Cuando la tabla no cabe |
| [`broadcast_udf.py`](broadcast_udf.py) | Reglas difundidas para una UDF |
| [`acumuladores.py`](acumuladores.py) | El accumulator que cuenta dos veces |
