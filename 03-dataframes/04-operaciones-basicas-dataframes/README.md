# Operaciones básicas con DataFrames

Calcula el importe de cada línea de pedido con select, filter y withColumn, y compáralo con la columna importe de ventas.csv.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/04-operaciones-basicas-dataframes
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`lineas.py`](lineas.py) | Elegir columnas y filas |
| [`importe.py`](importe.py) | El importe de cada línea |
| [`comparar.py`](comparar.py) | ¿Cuadra con ventas.csv? |
| [`varias.py`](varias.py) | Varias columnas de golpe |
| [`fallo.py`](fallo.py) | El fallo: `and` y los paréntesis |
