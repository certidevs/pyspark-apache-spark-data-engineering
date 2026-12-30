# Nulos y condicionales en PySpark

Analiza las 62 filas sin ciudad en Brújula, entiende la lógica de tres valores, cruza nulos con eqNullSafe y usa when, otherwise, coalesce y nullif en PySpark 4.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/07-nulos-condicionales
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`nulos_explorar.py`](nulos_explorar.py) | Contar nulos y la lógica de tres valores |
| [`nulos_join.py`](nulos_join.py) | Cruzar nulos con eqNullSafe |
| [`nulos_condicionales.py`](nulos_condicionales.py) | Medias, fillna en silencio, when y nullif |
