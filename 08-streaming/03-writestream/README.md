# writeStream: escritura de streams y output modes

Escribe un flujo con writeStream en PySpark. Elige el modo de salida y el trigger, guarda el resultado en una tabla Delta y fusiona cada lote por clave con foreachBatch.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/03-writestream
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`modos.py`](modos.py) | Tres modos sobre el mismo recuento |
| [`tabla.py`](tabla.py) | Escribir en una tabla Delta |
| [`tabla_con_nombre.py`](tabla_con_nombre.py) | Escribir en una tabla Delta |
| [`fusion.py`](fusion.py) | Un lote por pedido: foreachBatch con MERGE |

Falla a propósito, porque la lección enseña ese error:

- `modos.py append`: `AnalysisException`, un recuento sin *watermark* puede cambiar después
