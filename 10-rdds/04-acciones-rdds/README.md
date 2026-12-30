# Acciones de RDDs

Qué acciones de RDD devuelven datos al driver y cuáles se ejecutan en el clúster: collect frente a take y count, el riesgo de countByKey, el fallo de fold, foreach, saveAsTextFile y stats frente a describe.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 10-rdds/04-acciones-rdds
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`acciones_driver.py`](acciones_driver.py) | Muestras seguras frente a collect() y countByKey() |
| [`reduce_fold_stats.py`](reduce_fold_stats.py) | reduce(), fold() y la trampa del valor inicial |
| [`guardar_rdd.py`](guardar_rdd.py) | foreach() y saveAsTextFile() se quedan en el clúster |
