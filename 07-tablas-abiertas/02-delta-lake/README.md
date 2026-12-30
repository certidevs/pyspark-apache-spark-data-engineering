# Delta Lake con PySpark

Corta una escritura de Parquet y de Delta a mitad y comprueba qué queda: el registro de Delta conserva la tabla, su historial y la posibilidad de volver atrás.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 07-tablas-abiertas/02-delta-lake
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`delta_corte.py`](delta_corte.py) | Cortar una escritura a la mitad |
| [`delta_historial.py`](delta_historial.py) | El registro y el historial |
| [`delta_esquema.py`](delta_esquema.py) | Añadir una columna sin romper la tabla |
| [`delta_organizacion.py`](delta_organizacion.py) | Organizar los ficheros: `CLUSTER BY` y `ZORDER` |
| [`delta_vacuum.py`](delta_vacuum.py) | `VACUUM` rompe el viaje en el tiempo |
