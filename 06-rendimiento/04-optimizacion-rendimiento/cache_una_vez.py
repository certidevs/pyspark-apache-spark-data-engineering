import time

from pyspark.sql import functions as F

from consultas import spark, ventas


def total_por_canal():
    inicio = time.perf_counter()
    ventas.groupBy("canal").agg(F.sum("importe")).collect()
    return time.perf_counter() - inicio


sin_cache, primer_uso, segundo_uso = [], [], []
for vuelta in range(5):
    sin_cache.append(total_por_canal())
    ventas.cache()
    primer_uso.append(total_por_canal())
    segundo_uso.append(total_por_canal())
    ventas.unpersist(blocking=True)

for nombre, medidos in (
    ("Sin caché", sin_cache),
    ("Con caché, primer uso", primer_uso),
    ("Con caché, segundo uso", segundo_uso),
):
    print(f"{nombre:<24}{min(medidos[1:]):6.2f} s")
spark.stop()
