import time

from consultas import difusion, filtro, informe, lento, sin_reparto, spark

versiones = {
    "0. Tal como está": (lento, False),
    "1. Filtro con columnas": (filtro, False),
    "2. Sin repartition": (sin_reparto, False),
    "3. Con F.broadcast": (difusion, False),
    "4. Con caché": (difusion, True),
}
tiempos = {nombre: [] for nombre in versiones}

for vuelta in range(5):
    for nombre, (base, usar_cache) in versiones.items():
        inicio = time.perf_counter()
        if usar_cache:
            base.cache()
        informe(base)
        tiempos[nombre].append(time.perf_counter() - inicio)
        base.unpersist(blocking=True)

for nombre, medidos in tiempos.items():
    print(f"{nombre:<24}{min(medidos[1:]):6.2f} s")
spark.stop()
