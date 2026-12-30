# Joins entre flujos y eventos repetidos

Quita los pedidos repetidos con dropDuplicatesWithinWatermark y cruza pedidos con pagos con un join externo entre dos flujos. Con watermark y condición de tiempo, cuenta los pedidos sin pago en una hora.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/06-joins-entre-flujos
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`repetidos.py`](repetidos.py) | Avisos repetidos |
| [`pagos_pendientes.py`](pagos_pendientes.py) | Pedidos sin pago |
| [`martes.py`](martes.py) | Pedidos sin pago |
| [`sin_hora.py`](sin_hora.py) | Sin condición de tiempo |

Falla a propósito, porque la lección enseña ese error:

- `sin_hora.py externo`: `AnalysisException`, falta la condición de tiempo
