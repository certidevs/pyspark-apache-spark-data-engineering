# Chuleta de tablas abiertas y cargas

## Escribir ficheros

| Modo | Si el destino ya existe |
|---|---|
| `errorifexists` | Falla con `PATH_ALREADY_EXISTS`. Es el modo por defecto |
| `append` | Añade las filas. Si repites la carga, salen dos veces |
| `overwrite` | Borra el destino y escribe lo nuevo |
| `ignore` | No escribe y no avisa |

Para cambiar solo los meses que traes, `.option("partitionOverwriteMode", "dynamic")` con `overwrite` y `partitionBy`.

## Delta

```python
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

spark = configure_spark_with_delta_pip(
    SparkSession.builder.appName("chuleta-delta")
    .master("local[2]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
).getOrCreate()
RUTA = str(Path("tablas/chuleta_pedidos").resolve())

ayer = spark.createDataFrame([(1, "pendiente"), (2, "pagado")], "pedido_id int, estado string")
ayer.write.format("delta").mode("overwrite").save(RUTA)

# Actualiza los que ya están e inserta los nuevos: se puede repetir sin duplicar
hoy = spark.createDataFrame([(1, "pagado"), (3, "pendiente")], "pedido_id int, estado string")
tabla = DeltaTable.forPath(spark, RUTA)
(
    tabla.alias("t")
    .merge(hoy.dropDuplicates(["pedido_id"]).alias("n"), "t.pedido_id = n.pedido_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

spark.sql(f"DESCRIBE HISTORY delta.`{RUTA}`").select("version", "operation").show()
spark.read.format("delta").option("versionAsOf", 0).load(RUTA).show()     # la tabla de antes
```

| Quieres | Usa |
|---|---|
| Añadir una columna nueva | `.option("mergeSchema", "true")` con `append` |
| Volver a una versión | `tabla.restoreToVersion(0)` |
| Juntar ficheros pequeños | `OPTIMIZE` |
| Ordenar los ficheros por una columna que filtras mucho | `CLUSTER BY (fecha)` al crear la tabla |
| Borrar los ficheros que ya no se usan | `VACUUM`. Las versiones que los necesitaban dejan de poder leerse |
| Guardar cómo era antes cada fila | Columnas `desde` y `hasta` y un `MERGE` que cierra la anterior |

## Delta o Iceberg

| Pregunta | Delta | Iceberg |
|---|---|---|
| ¿Dónde encaja mejor? | Spark y Databricks | Varios motores sobre la misma tabla |
| ¿Cómo se parte por mes? | Con una columna o con `CLUSTER BY` | `PARTITIONED BY (months(fecha))`, sin columna extra |
| ¿Trae `MERGE`, historial y vuelta atrás? | Sí | Sí |

## Leer de una API

- Un bucle en el driver sirve para pocas páginas: se piden de una en una.
- Con una `DataSource` propia, Spark pide una página por tarea y repite solo la que falla.

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| `DELTA_METADATA_MISMATCH` | Las columnas no coinciden: corrige el lote o usa `mergeSchema` |
| `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | El lote trae dos veces la misma clave: quédate con la última antes del `MERGE` |
| `DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION` | `VACUUM` ya borró los ficheros de esa versión |
| `DELTA_TABLE_NOT_FOUND` | La ruta no es una tabla Delta: usa la ruta absoluta con `Path(...).resolve()` |
