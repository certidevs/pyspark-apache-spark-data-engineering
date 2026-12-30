# Sistemas de recomendación con ALS

Recomienda productos de Brújula con ALS sobre las opiniones de los clientes. Con una media de 2,62 opiniones por usuario, ALS da un RMSE mayor que el modelo que siempre predice la media. En MovieLens, con unas 165 opiniones por usuario, ALS mejora esa referencia. También verás cómo ofrecer una lista de más vendidos a quien no tiene historial y cómo usar las compras como datos implícitos.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/07-sistemas-recomendacion
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`opiniones.py`](opiniones.py) | Opiniones de Brújula: ALS pierde contra la media |
| [`movielens.py`](movielens.py) | El mismo ALS gana con datos densos: MovieLens |
| [`recomendar.py`](recomendar.py) | Recomendar de verdad: top-3 y reserva de más vendidos |
| [`implicitos.py`](implicitos.py) | Datos implícitos: las compras como señal |
