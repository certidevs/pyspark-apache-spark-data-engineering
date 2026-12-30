# Una API como fuente de datos

Lee las existencias del almacén de Brújula, servidas por una API en cuatro páginas, primero con un bucle en el driver y después como una DataSource propia repartida en cuatro particiones.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 07-tablas-abiertas/05-fuente-datos-python
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

Deja `uv run almacen.py` en una terminal y ejecuta los demás programas en otra, también dentro de `brujula-spark`. La API se para con `Ctrl+C`.

| Fichero | Apartado del curso |
| --- | --- |
| [`almacen_bucle.py`](almacen_bucle.py) | Lo de siempre: un bucle en el driver |
| [`almacen_fuente.py`](almacen_fuente.py) | Una DataSource con una partición por página |

Falla a propósito, porque la lección enseña ese error:

- `almacen_bucle.py` con `uv run almacen.py --averia`: el 503 de la página 3 detiene el bucle
