# Funciones de pandas por grupos

Ajusta una recta a las ventas mensuales de cada producto con applyInPandas y decide cuándo basta una agregación o una función de Spark.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/06-pandas-por-grupos
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`tendencia_producto.py`](tendencia_producto.py) | Una recta por producto |
| [`solo_pendiente.py`](solo_pendiente.py) | Si el resultado es un solo número |
| [`lotes.py`](lotes.py) | Lotes sin agrupar con mapInPandas |
| [`fallos_pandas.py`](fallos_pandas.py) | Tres fallos que conviene ver |
