# Optimización del rendimiento en PySpark

Un informe lento sobre tres millones de líneas y cuatro cambios medidos uno a uno: filtrar antes, quitar un shuffle, difundir la tabla pequeña y usar la caché.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 06-rendimiento/04-optimizacion-rendimiento
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`preparar_ventas.py`](preparar_ventas.py) | Al principio de la lección |
| [`consultas.py`](consultas.py) | El informe lento y tres correcciones |
| [`planes_informe.py`](planes_informe.py) | Lee el plan antes de tocar nada |
| [`medir.py`](medir.py) | Mide un cambio cada vez |
| [`cache_nivel.py`](cache_nivel.py) | Cambiar el nivel de la caché no hace nada |
| [`cache_una_vez.py`](cache_una_vez.py) | Guardar en caché lo que se usa una vez |
| [`aqe_por_defecto.py`](aqe_por_defecto.py) | AQE ya viene activo |
