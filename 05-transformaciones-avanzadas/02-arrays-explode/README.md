# Arrays y explode en PySpark

Agrupa las líneas de un pedido en un array, transforma sus elementos sin abrirlo y evita perder filas o multiplicar totales al usar explode.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/02-arrays-explode
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`pedidos_lista.py`](pedidos_lista.py) | Agrupar líneas en una lista y abrirlas con explode |
| [`arrays_funciones.py`](arrays_funciones.py) | Transformar y resumir sin abrir la lista |
| [`arrays_zip_doble.py`](arrays_zip_doble.py) | El fallo de los totales: abrir dos listas a la vez |
| [`arrays_indice_error.py`](arrays_indice_error.py) | Pedir una posición que no existe |

Falla a propósito, porque la lección enseña ese error:

- `arrays_indice_error.py`: `INVALID_ARRAY_INDEX`, el array tiene menos elementos
