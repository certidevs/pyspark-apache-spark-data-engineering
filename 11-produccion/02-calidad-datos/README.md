# Calidad de datos: publicar o parar

Mide una carga con Observation, escríbela en una tabla de espera y decide si publicarla o detenerla antes de cambiar lo que lee Brújula.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 11-produccion/02-calidad-datos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`calidad.py`](calidad.py) | Al principio de la lección |
| [`restriccion.py`](restriccion.py) | CHECK como última barrera |

Falla a propósito, porque la lección enseña ese error:

- `calidad.py mala`: termina con código 1 porque falta medio fichero
