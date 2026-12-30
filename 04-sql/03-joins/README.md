# Joins en PySpark

Cuenta filas antes y después de unir pedidos, líneas y clientes, encuentra los clientes sin compras y controla cuándo Spark difunde una tabla.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/03-joins
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`conteo_joins.py`](conteo_joins.py) | Contar antes y después de unir |
| [`sin_compras.py`](sin_compras.py) | Clientes sin compras |
| [`columna_ambigua.py`](columna_ambigua.py) | Una columna que aparece dos veces |
| [`lateral.py`](lateral.py) | Las dos líneas más caras de cada pedido |
| [`broadcast_inner.py`](broadcast_inner.py) | Broadcast cuando una tabla es pequeña |
| [`broadcast_full.py`](broadcast_full.py) | Broadcast cuando una tabla es pequeña |

Falla a propósito, porque la lección enseña ese error:

- `columna_ambigua.py`: `AMBIGUOUS_REFERENCE`, la misma columna está en las dos tablas
