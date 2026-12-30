# Chuleta de producción

## Probar una transformación

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

spark = SparkSession.builder.appName("chuleta-produccion").master("local[2]").getOrCreate()


def quitar_cancelados(pedidos):
    return pedidos.filter(F.col("estado") != "Cancelado")


def test_quita_los_cancelados():
    entrada = spark.createDataFrame([(1, "Pagado"), (2, "Cancelado")], "pedido_id int, estado string")
    esperado = spark.createDataFrame([(1, "Pagado")], "pedido_id int, estado string")
    assertDataFrameEqual(quitar_cancelados(entrada), esperado)


test_quita_los_cancelados()
```

- La transformación, en una función que recibe y devuelve un DataFrame. Leer y escribir, fuera.
- Pocas filas escritas a mano, una por caso raro: nulo, repetido, texto en un número.
- Una sola sesión para todas las pruebas: `@pytest.fixture(scope="session")`.
- `assertSchemaEqual` aparte: comparar filas no comprueba si una columna admite nulos.

## Medir la calidad mientras escribes

```python
from pyspark.sql import Observation

carga = Observation("carga")
pedidos = spark.createDataFrame([(1, 10.0), (2, None)], "pedido_id int, importe double")
medido = pedidos.observe(
    carga,
    F.count("*").alias("filas"),
    F.sum(F.col("importe").isNull().cast("int")).alias("sin_importe"),
)
medido.write.mode("overwrite").parquet("salida/chuleta_espera")
print(carga.get)
```

| Lo que pasa | Qué hacer |
|---|---|
| Una fila mala | Apartarla con su motivo |
| Un dato raro pero posible | Avisar y seguir |
| Faltan demasiadas filas | Parar **antes** de publicar: quien lee conserva la versión de ayer |

## Lanzarlo

```bash
uv run spark-submit --master "local[2]" --conf spark.ui.enabled=false carga.py --canal Web
echo $?     # 0 si ha ido bien. Tu programa tiene que terminar con otro número si falla
```

| Dónde pones un ajuste | Quién gana |
|---|---|
| En el programa, con `.config(...)` | El primero |
| En la orden, con `--conf` | El segundo |
| En `spark-defaults.conf` | El último |

Pon en la orden lo que cambia de un entorno a otro y no lo fijes en el programa.

## Spark Connect

```python
remota = 'SparkSession.builder.remote("sc://localhost:15002").getOrCreate()'
```

El cliente solo envía el plan. Las rutas son las del servidor, no hay `sparkContext` ni RDD, y una columna mal escrita puede no fallar hasta que pides datos.

## Pipelines declarativos

| Pieza | Para qué |
|---|---|
| `@dp.table` | Una tabla que recibe datos nuevos en flujo |
| `@dp.materialized_view` | Un resultado que se calcula entero |
| `spark-pipelines dry-run` | Comprueba el grafo y las columnas sin escribir |
| `spark-pipelines run` | Ejecuta las tablas en su orden |
| `--full-refresh tabla` | Vuelve a calcular una desde cero |

## Si algo falla

| Lo que ves | Qué mirar |
|---|---|
| `PATH_NOT_FOUND` en un servidor | La ruta existe en tu equipo, no en el suyo |
| El programa falla y el planificador lo da por bueno | Un `except` que se traga el error: vuelve a lanzarlo o termina con `sys.exit(1)` |
| `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` | Una fila incumple un `CHECK` de la tabla |
| `JVM_ATTRIBUTE_NOT_SUPPORTED` | Usas algo que Spark Connect no tiene, como `sparkContext` |
| `AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE` | Esa tabla no admite cambios por fila |
