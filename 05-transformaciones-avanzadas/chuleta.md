# Chuleta de transformaciones avanzadas

## Dar la vuelta a una tabla

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("chuleta-transformaciones").master("local[2]").getOrCreate()
ventas = spark.read.csv("datos/ventas.csv", header=True, inferSchema=True)

ancho = (
    ventas.withColumn("mes", F.month("fecha"))
    .groupBy("canal")
    .pivot("mes", [1, 2, 3])           # con la lista no tiene que buscar los valores
    .agg(F.sum("importe"))
)
largo = ancho.unpivot(["canal"], ["1", "2", "3"], "mes", "importe")
largo.show(3)
```

Un mes que no está en la lista de `pivot` desaparece sin avisar.

## Listas, estructuras y mapas

```python
pedidos = ventas.groupBy("pedido_id").agg(
    F.collect_list(F.struct("producto", "importe")).alias("lineas")
)
pedidos.select(
    "pedido_id",
    F.size("lineas").alias("cuantas"),
    F.transform("lineas", lambda x: x["producto"]).alias("productos"),
    F.exists("lineas", lambda x: x["importe"] > 100).alias("hay_cara"),
).show(3, truncate=False)
pedidos.select("pedido_id", F.explode("lineas").alias("linea")).select("pedido_id", "linea.*").show(3)
```

| Tienes | Usa |
|---|---|
| Los mismos campos en todas las filas | `struct`: `withField`, `dropFields` y `direccion.ciudad` |
| Campos distintos en cada fila | `map`: `F.try_element_at("atributos", F.lit("color"))` da nulo si no está |
| Un JSON que cambia de forma | `VARIANT` |
| Una lista vacía que no quieres perder | `explode_outer` en vez de `explode` |

No abras dos listas a la vez con dos `explode`: salen todas las combinaciones y los totales crecen. Únelas antes con `F.arrays_zip`.

## JSON con VARIANT

```python
eventos = spark.read.option("singleVariantColumn", "v").json("datos/eventos_web.jsonl")
eventos.select(
    F.try_variant_get("v", "$.tipo", "string").alias("tipo"),
    F.try_variant_get("v", "$.pedido_id", "int").alias("pedido_id"),
).show(3)
```

## Fechas, texto y nulos

| Quieres | Usa |
|---|---|
| Leer dos formatos de fecha | `F.coalesce(F.try_to_date("f", "dd/MM/yyyy"), F.try_to_date("f", "yyyy-MM-dd"))` |
| El primer día del mes | `F.trunc("fecha", "month")` |
| La hora en punto | `F.date_trunc("hour", "momento")` |
| Días entre dos fechas | `F.datediff("fin", "inicio")` |
| Un importe como `1.234,50 €` | Quita puntos y símbolos con `regexp_replace`, cambia la coma por un punto y usa `try_cast` |
| Unir textos aunque falte alguno | `F.concat_ws(" ", "nombre", "apellido")`; `concat` da nulo si uno es nulo |
| Comparar dos columnas con nulos | `F.col("a").eqNullSafe(F.col("b"))` |
| El primer valor que no sea nulo | `F.coalesce("a", "b", F.lit(0))` |

`regexp_extract` devuelve un texto vacío, no un nulo, cuando no encuentra nada. `yyyy` es el año; `YYYY` es el de la semana y Spark no lo admite.

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| `CANNOT_PARSE_TIMESTAMP` | Hay fechas en otro formato: `F.try_to_date` y cuenta los nulos |
| `DATETIME_WEEK_BASED_PATTERN` | Cambia `YYYY` por `yyyy` |
| `INVALID_VARIANT_CAST` | `try_variant_get` en vez de `variant_get` |
| `FIELD_NOT_FOUND` | Ese campo no está en la estructura: mira `printSchema()` |
| `INVALID_ARRAY_INDEX` | La lista es más corta: `F.get` o `F.try_element_at` |
