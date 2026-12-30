# readStream: lectura de streams en PySpark

Lee una carpeta de ficheros como un flujo con readStream. Escribe el esquema, reparte los ficheros en lotes y evita los ficheros que aún se están copiando.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/02-readstream
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`sin_esquema.py`](sin_esquema.py) | Sin esquema no hay flujo |
| [`por_fichero.py`](por_fichero.py) | Un lote por fichero |
| [`ritmo.py`](ritmo.py) | Ritmo del progreso |

Falla a propósito, porque la lección enseña ese error:

- `sin_esquema.py`: `IllegalArgumentException`, un flujo de ficheros lleva siempre su esquema escrito
