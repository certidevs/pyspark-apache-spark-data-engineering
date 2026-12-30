# 10. RDDs: Resilient Distributed Datasets

- [Creación de RDDs](01-creacion-rdds/): Qué es un RDD en PySpark, cómo compararlo con DataFrames, cómo crearlo con parallelize, textFile, binaryFiles y df.rdd, y por qué no existe en Spark Connect.
- [Transformaciones básicas de RDDs](02-transformaciones-rdds/): Equivalencia entre map, filter, flatMap, distinct, mapPartitions, sample y union en RDDs y sus operaciones en DataFrames, con el fallo de partir CSV a mano y la copia de variables en closures.
- [RDDs de clave-valor](03-rdds-clave-valor/): Por qué reduceByKey mueve mucho menos que groupByKey en Spark, cómo calcular medias correctamente con aggregateByKey, cómo hacer joins y cogroup, y por qué mapValues conserva el reparto.
- [Acciones de RDDs](04-acciones-rdds/): Qué acciones de RDD devuelven datos al driver y cuáles se ejecutan en el clúster: collect frente a take y count, el riesgo de countByKey, el fallo de fold, foreach, saveAsTextFile y stats frente a describe.
- [Persistencia y caché de RDDs](05-persistencia-rdds/): Qué nivel usa realmente RDD.cache() frente a DataFrames, por qué en Python no existen niveles _SER, qué pasa cuando no cabe en memoria y por qué cambiar de nivel falla sin unpersist().

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): total de importes por canal con RDD; persistir un RDD transformado.
