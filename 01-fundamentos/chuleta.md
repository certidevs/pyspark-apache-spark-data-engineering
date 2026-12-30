# Chuleta de fundamentos

## Un programa completo

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ventas").master("local[4]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv("datos/ventas.csv", header=True, inferSchema=True)
total = ventas.groupBy("canal").agg(F.sum("importe").alias("total"))
total.orderBy(F.desc("total")).show()

spark.stop()
```

## Quién hace qué

| Pieza | Qué hace |
|---|---|
| Driver | Ejecuta tu programa, prepara el plan y recibe los resultados |
| Executor | Proceso que ejecuta tareas y guarda datos en memoria |
| Gestor del clúster | Reparte las máquinas entre las aplicaciones |
| Trabajo (*job*) | Lo que lanza una acción |
| Etapa (*stage*) | Las tareas que se hacen sin mover datos entre particiones |
| Tarea (*task*) | El trabajo de una sola partición |

En tu equipo, `local[4]` usa un único proceso con cuatro hilos: hasta cuatro tareas a la vez.

## Qué espera y qué calcula

| Solo apunta el plan | Pone a Spark a trabajar |
|---|---|
| `select`, `filter`, `withColumn` | `show()`, `count()`, `first()` |
| `groupBy().agg()`, `join`, `orderBy` | `collect()`, `toPandas()` |
| `spark.read` con esquema | `write` |

Con `df.explain()` ves el plan sin ejecutarlo.

## Python o Scala

- Con las funciones de `F` o con SQL calcula Java: el lenguaje en el que escribes no cambia el tiempo.
- Una UDF de Python saca las filas de Java y las devuelve. Eso es lo que frena.

## Si algo falla

| Lo que ves | Qué mirar |
|---|---|
| `UNRESOLVED_COLUMN` | El nombre de la columna: el error propone los parecidos |
| El error sale al pedir el resultado, no donde escribiste la operación | Es normal: Spark calcula al llegar a la acción |
| El programa se queda sin memoria al final | `collect()` y `toPandas()` lo traen todo al driver: filtra o agrupa antes |
