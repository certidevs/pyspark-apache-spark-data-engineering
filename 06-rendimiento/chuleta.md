# Chuleta de rendimiento

## El método

1. Mide el tiempo del programa tal como está.
2. Lee el plan y la interfaz web: busca la etapa más lenta y su tarea más lenta.
3. Cambia **una** cosa.
4. Vuelve a medir y comprueba que el resultado es el mismo.

## Qué causa lo que ves

| Lo que ves | Causa | Primer arreglo |
|---|---|---|
| Una tarea muy por encima de la mediana | Una clave con muchas más filas | Difundir la otra tabla, salting o AQE |
| Cientos de MB de *spill* a disco | Poca memoria por tarea | Más particiones o más memoria |
| Miles de tareas de milisegundos | Demasiadas particiones | Menos particiones o dejar actuar a AQE |
| `SortMergeJoin` con una tabla pequeña | Spark no sabe que es pequeña | `F.broadcast(pequena)` |
| `PushedFilters: []` | El filtro no llega al fichero | Compara la columna sin transformarla |
| `BatchEvalPython` | Una UDF de Python | Una función de `F` o de SQL |

## Particiones y caché

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

spark = SparkSession.builder.appName("chuleta-rendimiento").master("local[4]").getOrCreate()
ventas = spark.read.csv("datos/ventas.csv", header=True, inferSchema=True)
productos = spark.read.csv("datos/productos.csv", header=True, inferSchema=True)

print(ventas.rdd.getNumPartitions())
por_canal = ventas.repartition(8, "canal")          # mueve los datos
menos = por_canal.coalesce(2)                       # junta particiones sin moverlos todos
unido = ventas.join(F.broadcast(productos), "producto")
unido.explain()

ventas.persist(StorageLevel.MEMORY_AND_DISK)        # solo si se usa más de una vez
ventas.count()                                      # la caché se llena con la primera acción
ventas.unpersist()                                  # antes de cambiar de nivel, suéltala
```

| Quieres | Usa |
|---|---|
| Repartir de nuevo por una clave | `repartition(n, "clave")` |
| Bajar el número de ficheros de salida | `coalesce(n)` |
| Cambiar las particiones tras un `join` o un `groupBy` | `spark.sql.shuffle.partitions` |
| Leer solo un mes | `write.partitionBy("anio", "mes")` y filtrar por esas columnas |

Escribe los nombres de las columnas de partición sin tildes ni eñes: acaban en la ruta de los ficheros.

## Claves con demasiadas filas

- **La otra tabla es pequeña:** difúndela. No hay que repartir nada.
- **Las dos son grandes:** AQE parte las particiones muy grandes en un `join`, si superan sus umbrales.
- **AQE no llega:** añade una sal a la tabla grande y copia la otra una vez por cada valor de la sal.
- **La clave que se repite es nula:** en un `inner` no va a casar con nada. Fíltrala antes.

## Mirar un trabajo que ya terminó

```bash
mkdir -p registros/eventos
export SPARK_HOME="$(uv run python -c "import pyspark; print(pyspark.__path__[0])")"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$PWD/registros/eventos"
$SPARK_HOME/sbin/start-history-server.sh     # http://localhost:18080
$SPARK_HOME/sbin/stop-history-server.sh
```

El programa tiene que haberse ejecutado con `spark.eventLog.enabled=true` y `spark.eventLog.dir` en esa carpeta.

## Contadores

Un *accumulator* dentro de una transformación suma de más si Spark repite una tarea o recalcula el DataFrame. Para contar mientras escribes, usa `observe`.
