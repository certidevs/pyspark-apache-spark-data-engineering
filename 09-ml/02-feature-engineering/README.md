# Feature Engineering con MLlib

Convierte los pedidos de cada cliente en variables para el modelo de Brújula: días desde la última compra, número de pedidos, gasto y canal habitual, siempre antes de la fecha de corte. Compara OneHotEncoder y TargetEncoder para la ciudad y mira el vector de una fila posición a posición.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/02-feature-engineering
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`variables.py`](variables.py) | De pedidos a variables de cliente |
| [`fuga.py`](fuga.py) | La columna que se cuela del futuro |
| [`ciudad.py`](ciudad.py) | La ciudad: diez posiciones o un número |
| [`seleccionar.py`](seleccionar.py) | Elegir variables sin mirar la etiqueta de la prueba |
| [`texto.py`](texto.py) | Texto: TF-IDF sobre los nombres de producto |
