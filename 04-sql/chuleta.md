# Chuleta de Spark SQL

## Vistas, parámetros y tuberías

```python
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("chuleta-sql").master("local[2]").getOrCreate()
pedidos = spark.read.csv(
    "datos/pedidos.csv",
    header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, canal string, estado string",
)
pedidos.createOrReplaceTempView("pedidos")

# Los valores van en args, nunca dentro del texto
spark.sql("SELECT count(*) AS n FROM pedidos WHERE canal = :canal", args={"canal": "Web"}).show()

# De arriba abajo, como un DataFrame
spark.sql("""
    FROM pedidos
    |> WHERE estado <> 'Cancelado'
    |> AGGREGATE count(*) AS n GROUP BY canal
    |> ORDER BY n DESC
""").show()

# El último pedido de cada cliente
spark.sql("""
    SELECT cliente_id, pedido_id, fecha
    FROM pedidos
    QUALIFY row_number() OVER (PARTITION BY cliente_id ORDER BY fecha DESC, pedido_id DESC) = 1
""").show(3)

# Lo mismo con DataFrames
w = Window.partitionBy("cliente_id").orderBy(F.desc("fecha"), F.desc("pedido_id"))
pedidos.withColumn("n", F.row_number().over(w)).filter("n = 1").drop("n").show(3)
```

## Qué join

| Quieres | Tipo |
|---|---|
| Solo lo que está en los dos lados | `inner` |
| Todo lo de la izquierda, con nulos si falta | `left` |
| Lo de la izquierda que **no** está en la derecha | `left_anti` |
| Lo de la izquierda que está en la derecha, sin sus columnas | `left_semi` |
| Unas pocas filas por cada fila | `LATERAL` |

Cuenta las filas antes y después. Si salen más, la clave se repite en el otro lado.

## Ventanas

| Función | Qué da |
|---|---|
| `row_number()` | 1, 2, 3, 4: sin empates |
| `rank()` | 1, 2, 2, 4: salta después de un empate |
| `dense_rank()` | 1, 2, 2, 3: no salta |
| `lag(columna)` / `lead(columna)` | El valor de la fila anterior o de la siguiente |
| `last(columna)` | Con `orderBy` y sin marco, el de la fila actual. Para el último de verdad: `rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)` |

Una ventana sin `partitionBy` lleva todos los datos a una sola partición.

## Tu propia función, de más rápida a más lenta

1. Una función de `F` o de SQL que ya exista.
2. Una función SQL: `CREATE TEMPORARY FUNCTION`.
3. Una UDF con pandas o con Arrow, que recibe lotes.
4. Una UDF normal de Python, fila a fila.

Para trabajar con un grupo entero en pandas, `applyInPandas`. Si el resultado es un número por grupo, suele bastar `agg`.

## Leer el plan

`df.explain("formatted")` y busca:

| En el plan | Significa |
|---|---|
| `ReadSchema` | Las columnas que lee de verdad |
| `PushedFilters` | Los filtros que se aplican al leer |
| `Exchange` | Aquí se mueven datos entre particiones |
| `BroadcastHashJoin` | Copia la tabla pequeña a todos |
| `SortMergeJoin` | Mueve y ordena las dos tablas |
| `BatchEvalPython` | Una UDF de Python: el optimizador no ve lo que hay dentro |

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| `UNBOUND_SQL_PARAMETER` | Falta ese nombre en `args` |
| `MISSING_AGGREGATION` | Añade la columna al `GROUP BY`, o usa `GROUP BY ALL` |
| `AMBIGUOUS_REFERENCE` | La columna está en las dos tablas: une con `on="pedido_id"` o quita una |
