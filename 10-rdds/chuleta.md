# Chuleta de RDD

En código nuevo, usa DataFrames. Esto te sirve para leer y mantener programas antiguos.

## Del RDD al DataFrame

| RDD | DataFrame |
|---|---|
| `map(f)` | `select(...)` o `withColumn(...)` |
| `filter(f)` | `filter(condición)` |
| `flatMap(f)` | `F.explode(F.split(...))` |
| `mapPartitions(f)` | `mapInPandas(f, esquema)` |
| `reduceByKey(f)` | `groupBy(clave).agg(...)` |
| `reduce(f)` | `agg(...)` |
| `take(n)` | `take(n)` o `limit(n)` |
| `saveAsTextFile(ruta)` | `write.text(ruta)` |

## Lo mismo, de las dos formas

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

spark = SparkSession.builder.appName("chuleta-rdd").master("local[2]").getOrCreate()
sc = spark.sparkContext

pares = sc.parallelize([("Web", 10.0), ("App", 5.0), ("Web", 20.0)], 2)
print(sorted(pares.reduceByKey(lambda a, b: a + b).collect()))

# La media necesita suma y cuenta: promediar medias da otro número
medias = (
    pares.mapValues(lambda x: (x, 1))
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .mapValues(lambda s: s[0] / s[1])
)
print(sorted(medias.collect()))

df = pares.toDF(["canal", "importe"])
df.groupBy("canal").agg(F.avg("importe")).show()

pares.persist(StorageLevel.MEMORY_AND_DISK)
pares.count()
pares.unpersist()
```

## Cuidado con

| Esto | Por qué |
|---|---|
| `groupByKey()` | Envía todos los valores por la red. `reduceByKey` suma antes de enviar |
| `collect()` y `countByKey()` | Lo traen todo al driver. Para mirar, `take(5)` |
| `fold(inicio, f)` | El valor inicial se aplica en cada partición: usa el neutro, 0 al sumar |
| `linea.split(",")` con un CSV | Se rompe si hay comas entre comillas: usa `spark.read.csv` |
| Cambiar una variable dentro de `map` | Cada worker cambia su copia. En tu programa sigue igual |
| `foreach(print)` | Escribe en los workers, no en tu pantalla |

## Si no cabe en memoria

| Nivel | Qué hace |
|---|---|
| `MEMORY_ONLY` | Vuelve a calcular lo que falta. Es el de `rdd.cache()` |
| `MEMORY_AND_DISK` | Pasa a disco lo que no cabe |
| `DISK_ONLY` | Todo a disco |

Con Spark Connect no hay `sparkContext` ni `df.rdd`: otra razón para pasar el código a DataFrames.
