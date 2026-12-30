# Operar un flujo: reinicios, cambios y vigilancia

Vigila un flujo con un StreamingQueryListener y lastProgress, mátalo a media escritura y comprueba la tabla al reiniciarlo. Mira qué cambios admite el mismo checkpoint.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/07-operar-streaming
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`vigila.py`](vigila.py) | Vigilar el flujo |
| [`cuenta.py`](cuenta.py) | Matarlo a media escritura |
| [`por_canal.py`](por_canal.py) | Qué admite el mismo checkpoint |

Fallan a propósito, porque la lección enseña ese error:

- `por_canal.py cliente_id`: el checkpoint guarda el estado con otra clave
- `vigila.py` en dos terminales a la vez: `ConcurrentModificationException`, dos programas no comparten checkpoint
