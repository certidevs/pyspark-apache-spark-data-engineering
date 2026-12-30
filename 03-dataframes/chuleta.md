# Chuleta de DataFrames

## Leer y calcular

```python
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("chuleta-df").master("local[2]").getOrCreate()

ventas = spark.read.csv(
    "datos/ventas.csv",
    header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, categoria string, producto string, "
    "unidades int, precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
caras = ventas.filter((F.col("importe") > 100) & (F.col("canal") == "Web"))
con_iva = ventas.withColumns({"iva": F.col("importe") * Decimal("0.21"), "mes": F.month("fecha")})
resumen = ventas.groupBy("canal").agg(
    F.count("*").alias("lineas"),
    F.countDistinct("pedido_id").alias("pedidos"),
    F.sum("importe").alias("total"),
)
resumen.orderBy(F.desc("total")).show()
```

## Elegir

| Necesitas | Usa |
|---|---|
| Dinero | `decimal(10,2)`; con `double` los céntimos no cuadran |
| Un instante, igual en todo el mundo | `TIMESTAMP` |
| Una hora de reloj, sin zona | `TIMESTAMP_NTZ` |
| Guardar para volver a leer con Spark | Parquet: conserva los tipos |
| Unir filas de dos tablas | `unionByName`; `union` empareja por posición |
| Quitar filas repetidas y que quede siempre la misma | Una ventana con `row_number()`; `dropDuplicates` no promete cuál deja |
| Contar distintos en muchos datos | `F.approx_count_distinct`, con un error pequeño y conocido |

## Filas que no encajan con el esquema

| Modo de lectura | Qué hace |
|---|---|
| `PERMISSIVE` | Pone nulos y puede guardar la fila en una columna aparte |
| `DROPMALFORMED` | La descarta sin avisar |
| `FAILFAST` | Detiene la lectura |

## Convertir sin que se pare

| En vez de | Usa | Qué devuelve si no puede |
|---|---|---|
| `cast("int")` | `try_cast("int")` | nulo |
| `a / b` | `F.try_divide(a, b)` | nulo |
| `F.element_at(lista, 9)` | `F.try_element_at(lista, F.lit(9))` | nulo |
| `lista[9]` | `F.get(lista, F.lit(9))` | nulo |

`F.get` cuenta desde 0 y `element_at` desde 1. Después, cuenta los nulos nuevos: son datos que no se han podido leer.

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| `CANNOT_CONVERT_COLUMN_INTO_BOOL` | Usa `&`, `\|` y `~` en vez de `and`, `or` y `not`, con cada condición entre paréntesis |
| `CAST_INVALID_INPUT` | Hay texto que no es un número: mira el valor que cita el error |
| `CAST_OVERFLOW` | El número no cabe en ese tipo: elige uno mayor |
| `DIVIDE_BY_ZERO` | Decide qué significa ese caso y usa `F.try_divide` o `F.when` |
| `FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME` | Un valor de Python no es del tipo del esquema: para `decimal`, pasa `Decimal("9.99")` |
| `count(columna)` da menos que `count(*)` | No cuenta los nulos |
