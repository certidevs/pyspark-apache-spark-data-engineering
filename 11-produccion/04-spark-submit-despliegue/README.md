# spark-submit y despliegue en producción

Ejecuta la carga de Brújula con spark-submit, comprueba los códigos de salida y lee un SparkApplication sin desplegarlo.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 11-produccion/04-spark-submit-despliegue
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`carga.py`](carga.py) | Anatomía de spark-submit |
| [`errores.py`](errores.py) | El código de salida es parte del contrato |
| [`configuracion.py`](configuracion.py) | La configuración tiene prioridad |
| [`operador.json`](operador.json) | Operador de Kubernetes: leer, no desplegar |
| [`revisar_operador.py`](revisar_operador.py) | Operador de Kubernetes: leer, no desplegar |
