# Esquemas y tipos de datos en PySpark

Declara el esquema de pedidos y ventas con StructType y con la cadena corta, y elige el tipo de cada columna: decimal para el dinero y timestamp con zona para las fechas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/02-esquemas-tipos-datos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`pedidos.py`](pedidos.py) | El esquema de pedidos, de dos formas |
| [`cadena.py`](cadena.py) | La cadena corta dice lo mismo |
| [`ventas.py`](ventas.py) | El dinero va en decimal |
| [`dinero.py`](dinero.py) | El dinero va en decimal |
| [`zonas.py`](zonas.py) | TIMESTAMP con zona y sin zona |
| [`anidados.py`](anidados.py) | Un ejemplo anidado, y nada más |
| [`desbordamiento.py`](desbordamiento.py) | El fallo: un número que no cabe |
