# Chuleta de machine learning con MLlib

## De los datos al modelo guardado

```python
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("chuleta-ml").master("local[2]").getOrCreate()
filas = [(float(i % 30), float(i % 7), "Web" if i % 3 else "App", float(i % 30 < 12)) for i in range(300)]
clientes = spark.createDataFrame(filas, "dias double, pedidos double, canal string, volvio double")
train, test = clientes.randomSplit([0.8, 0.2], seed=42)

flujo = Pipeline(stages=[
    StringIndexer(inputCol="canal", outputCol="canal_idx", handleInvalid="keep"),
    VectorAssembler(inputCols=["dias", "pedidos", "canal_idx"], outputCol="variables"),
    StandardScaler(inputCol="variables", outputCol="escaladas", withMean=True),
    LogisticRegression(featuresCol="escaladas", labelCol="volvio"),
])
modelo = flujo.fit(train)                              # solo con el entrenamiento
auc = BinaryClassificationEvaluator(labelCol="volvio")
print(round(auc.evaluate(modelo.transform(test)), 3))

modelo.write().overwrite().save("salida/chuleta_modelo")
PipelineModel.load("salida/chuleta_modelo").transform(test).select("volvio", "prediction").show(3)
```

`handleInvalid="keep"` evita que una categoría nueva detenga el programa al predecir.

## Antes de creerte el resultado

- Compáralo con lo más simple: la clase más frecuente o la media.
- Fija una fecha de corte. Las variables salen de antes y la etiqueta, de después.
- La prueba se usa una sola vez, al final. Para elegir, validación cruzada dentro del entrenamiento.
- Mira la variación entre pliegues: una diferencia menor que ella no dice nada.

## Qué métrica

| Problema | Métrica | Lo que esconde |
|---|---|---|
| Clases equilibradas | `accuracy` | Con pocas positivas, decir siempre que no puntúa alto |
| Pocas positivas | `precision`, `recall`, área bajo PR | Hay que elegir el umbral según lo que cuesta cada error |
| Un importe | RMSE y MAE, en euros | La media: mira el error por tramos |
| Grupos | Silueta | Sin escalar, manda la variable con números más grandes |
| Recomendar | RMSE frente a la media de cada producto | Con pocas opiniones por persona, la media gana |

## Ajustar sin gastar de más

Entrenamientos de una rejilla = combinaciones × pliegues + 1. Cuéntalos antes de lanzarla. `TrainValidationSplit` hace una sola división: cuesta menos y se fía de un único reparto.

## Quién entrena y quién predice

| Caso | Entrena | Predice |
|---|---|---|
| Un algoritmo de MLlib | Spark | Spark |
| Un modelo de scikit-learn ya entrenado | Un equipo | Spark, con `pandas_udf` |
| Un modelo por categoría | Un equipo por grupo, con `applyInPandas` | Spark, con `applyInPandas` |
| XGBoost con `SparkXGBClassifier` | Spark | Spark |

Si los datos caben en un equipo, scikit-learn sale más sencillo y suele ir más rápido.

## Recomendaciones con ALS

- `coldStartStrategy="drop"` quita de la evaluación a quien no salió en el entrenamiento.
- `implicitPrefs=True` cuando tienes compras o clics en vez de notas.
- Guarda una lista de los más vendidos para quien aún no tiene historial.
