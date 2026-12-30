# Evaluación y ajuste de modelos

Elige el modelo de "¿vuelve el cliente?" sin hacer trampas: separa la prueba antes de ajustar nada, cuenta los entrenamientos de la rejilla antes de lanzarla, compara familias junto a la variación entre pliegues y mide la prueba una sola vez.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/06-evaluacion-tuning
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`clientes.py`](clientes.py) | Separar selección y evaluación final |
| [`rejilla.py`](rejilla.py) | Contar la rejilla antes de lanzarla |
| [`pliegues.py`](pliegues.py) | Comparar familias junto a la variación entre pliegues |
| [`tvs.py`](tvs.py) | Reducir coste con una única validación |
| [`otra_division.py`](otra_division.py) | La prueba se usa una sola vez |
| [`final.py`](final.py) | La prueba se usa una sola vez |
