# Vistas temporales y Spark SQL

Registra pedidos y líneas como vistas temporales y saca las ventas por mes con SQL, con la misma consulta en DataFrames y un PIVOT por canal.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/01-vistas-temporales-sql
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`vistas.py`](vistas.py) | Registrar los ficheros como vistas |
| [`ventas_mes_df.py`](ventas_mes_df.py) | La misma consulta con DataFrames |
| [`plan_ventas.py`](plan_ventas.py) | La misma consulta con DataFrames |
| [`ventas_por_canal.py`](ventas_por_canal.py) | Una CTE y un PIVOT por canal |
| [`vista_global.py`](vista_global.py) | Vista temporal frente a vista global |
| [`vista_temporal_otra.py`](vista_temporal_otra.py) | Vista temporal frente a vista global |
| [`guardar_tabla.py`](guardar_tabla.py) | Guardar una tabla sin catálogo permanente |
| [`leer_tabla.py`](leer_tabla.py) | Guardar una tabla sin catálogo permanente |

Fallan a propósito, porque la lección enseña ese error:

- `vista_temporal_otra.py`: `TABLE_OR_VIEW_NOT_FOUND`, la vista temporal solo existe en la sesión que la creó
- `leer_tabla.py`: `TABLE_OR_VIEW_NOT_FOUND` al final, el nombre de la tabla no sobrevive al programa
