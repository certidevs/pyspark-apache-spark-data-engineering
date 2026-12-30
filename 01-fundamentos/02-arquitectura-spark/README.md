# Arquitectura de Apache Spark

Descubre qué hacen el driver, los executors y el gestor del clúster, y mide cómo los hilos se reparten ocho tareas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 01-fundamentos/02-arquitectura-spark
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

El programa espera a que pulses Intro para que puedas mirar Spark UI.

| Fichero | Apartado del curso |
| --- | --- |
| [`arquitectura_local.py`](arquitectura_local.py) | Ocho tareas y distintos hilos |
| [`limite_driver.py`](limite_driver.py) | No traigas todo al driver |
