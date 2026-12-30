# Transformaciones básicas de RDDs

Equivalencia entre map, filter, flatMap, distinct, mapPartitions, sample y union en RDDs y sus operaciones en DataFrames, con el fallo de partir CSV a mano y la copia de variables en closures.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 10-rdds/02-transformaciones-rdds
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`equivalencias_rdd_df.py`](equivalencias_rdd_df.py) | map, filter, flatMap y distinct frente a DataFrames |
| [`coma_comillas.py`](coma_comillas.py) | El fallo de partir líneas CSV a mano |
| [`particiones_recurso.py`](particiones_recurso.py) | mapPartitions y su equivalente mapInPandas |
| [`closure_trampa.py`](closure_trampa.py) | Por qué una lambda no cambia una variable de fuera |
