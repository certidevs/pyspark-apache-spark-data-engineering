# Clasificación con MLlib en PySpark

Compara regresión logística, bosque aleatorio, GBT, NaiveBayes y un árbol suelto sobre los clientes de Brújula que vuelven, frente a la referencia de decir siempre la clase más frecuente, y mira la matriz de confusión en clientes.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/03-clasificacion
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`comparar.py`](comparar.py) | Cinco modelos, los mismos datos |
| [`matriz.py`](matriz.py) | La matriz de confusión dice en clientes lo que el porcentaje oculta |
| [`peso_umbral.py`](peso_umbral.py) | Ponderar la clase que te importa |
