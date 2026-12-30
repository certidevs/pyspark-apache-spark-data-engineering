# Agrupación y agregación de DataFrames

Agrega las ventas por canal y por categoría con groupBy, rollup y grouping_id, y compara countDistinct con approx_count_distinct sobre tres millones de filas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/06-agrupacion-agregacion
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`canal.py`](canal.py) | Ventas, unidades y pedidos por canal |
| [`rollup.py`](rollup.py) | Subtotales y total con `rollup` |
| [`plan.py`](plan.py) | `stddev` sí se calcula por partes |
| [`conteo.py`](conteo.py) | El fallo: `count(columna)` no es `count(*)` |
| [`aprox.py`](aprox.py) | Exacto o aproximado |
