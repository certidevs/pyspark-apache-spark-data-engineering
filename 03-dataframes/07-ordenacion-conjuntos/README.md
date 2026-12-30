# Ordenación, conjuntos y operaciones de filas

Ordena las ventas por importe con orderBy y limit, y combina DataFrames con union, unionByName y exceptAll sin mezclar columnas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/07-ordenacion-conjuntos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`mayores.py`](mayores.py) | Los diez pedidos mayores |
| [`plan.py`](plan.py) | La ordenación global reparte los datos por rangos |
| [`duplicados.py`](duplicados.py) | Repetidas sin garantía |
| [`union.py`](union.py) | El fallo: `union` une por posición |
| [`exceptall.py`](exceptall.py) | El fallo: `union` une por posición |
