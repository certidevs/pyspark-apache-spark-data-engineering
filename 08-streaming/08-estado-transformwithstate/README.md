# Estado propio con transformWithState

Un StatefulProcessor guarda cada pedido, pone un temporizador a 60 minutos y avisa si el pago no llega. Exige RocksDB, se prueba con TwsTester y se mira con el lector statestore.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/08-estado-transformwithstate
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`procesador.py`](procesador.py) | Un procesador por pedido |
| [`prueba_procesador.py`](prueba_procesador.py) | Probarlo sin flujo |
| [`martes.py`](martes.py) | El flujo |
| [`avisos.py`](avisos.py) | El flujo |
| [`avisos_con_almacen.py`](avisos_con_almacen.py) | El flujo, con las líneas de RocksDB ya puestas |
| [`estado.py`](estado.py) | Mirar lo guardado |

Falla a propósito, porque la lección enseña ese error:

- `avisos.py` la primera vez: `transformWithState` necesita el almacén RocksDB, y la lección añade esas líneas después
