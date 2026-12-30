# Pipelines de MLlib en PySpark

Construye un Pipeline de MLlib que predice si un cliente de Brújula vuelve a comprar en 90 días, con el escalado dentro del entrenamiento y el modelo guardado para predecir después.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/01-pipelines-ml
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`preparar.py`](preparar.py) | Un cliente por fila, con una fecha de corte |
| [`pipeline.py`](pipeline.py) | El Pipeline: índice, vector, escala y modelo |
| [`guardar.py`](guardar.py) | Guardar el modelo y predecir en otro programa |
| [`predecir.py`](predecir.py) | Guardar el modelo y predecir en otro programa |
| [`keep.py`](keep.py) | Una categoría nueva no detiene el programa |
