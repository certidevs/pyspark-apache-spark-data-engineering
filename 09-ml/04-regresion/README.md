# Regresión con MLlib en PySpark

Predice cuánto gastará un cliente de Brújula en el trimestre siguiente con regresión lineal y bosque aleatorio, frente a predecir la media y frente a repetir su gasto anterior, en euros con RMSE y MAE.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/04-regresion
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`comparar.py`](comparar.py) | Dos modelos y dos referencias, en euros |
| [`coeficientes.py`](coeficientes.py) | Leer el modelo lineal: coeficientes y pValues |
| [`regularizacion.py`](regularizacion.py) | Encoger los coeficientes: L2 y L1 |
| [`residuos.py`](residuos.py) | Dónde se equivoca: residuos por tramo |
| [`extremos.py`](extremos.py) | Predicciones negativas: el modelo no sabe que el gasto no es negativo |
