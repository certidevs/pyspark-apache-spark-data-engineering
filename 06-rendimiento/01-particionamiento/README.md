# Particionamiento en PySpark

Cuenta particiones con spark_partition_id, mide cuántas conviene tener en un shuffle y escribe Parquet por anio y mes para leer solo un mes.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 06-rendimiento/01-particionamiento
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`particiones.py`](particiones.py) | Cuántas particiones hay y qué traen |
| [`shuffle_particiones.py`](shuffle_particiones.py) | Medir el número de particiones de shuffle |
| [`repartition_coalesce.py`](repartition_coalesce.py) | repartition mueve datos y coalesce no |
| [`partitionby.py`](partitionby.py) | Guardar por anio y mes para leer un solo mes |
| [`pushdown.py`](pushdown.py) | Saltar carpetas no es filtrar dentro del fichero |
| [`anio_tilde.py`](anio_tilde.py) | Cuando el identificador lleva tilde |

Falla a propósito, porque la lección enseña ese error:

- `anio_tilde.py`: `INVALID_IDENTIFIER`, una columna con eñe sin acentos graves
