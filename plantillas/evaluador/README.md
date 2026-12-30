# Evaluador con informe

Mide cuánto se equivoca un modelo de regresión y lo guarda en un fichero JSON que puedes comparar con el de la siguiente versión.

```python
from evaluador import evaluar

informe = evaluar(predicciones, "salida/informe.json", etiqueta="importe", prediccion="prediction")
print(informe)  # {'filas': 2500, 'rmse': 12.3456, 'mae': 8.7654}
```

`rmse` penaliza más los errores grandes y `mae` es el error medio, los dos en la unidad de tu columna.

Pruebas: `uv run pytest plantillas/evaluador`.
