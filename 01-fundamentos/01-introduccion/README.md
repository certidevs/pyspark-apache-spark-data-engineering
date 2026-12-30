# Introducción a Apache Spark

Prepara el proyecto Brújula, averigua con PySpark qué canal vende más y compara el resultado con pandas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 01-fundamentos/01-introduccion
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`ventas_canal.py`](ventas_canal.py) | Calcular los totales con Spark |
| [`ventas_pandas.py`](ventas_pandas.py) | Spark frente a pandas |
| [`ventas_columna_incorrecta.py`](ventas_columna_incorrecta.py) | Cuando una columna no existe |

Falla a propósito, porque la lección enseña ese error:

- `ventas_columna_incorrecta.py`: `UNRESOLVED_COLUMN.WITH_SUGGESTION`, una columna mal escrita
