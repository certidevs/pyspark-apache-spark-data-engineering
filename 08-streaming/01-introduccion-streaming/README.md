# Introducción a Structured Streaming

Lee avisos de pedidos que llegan en ficheros con Structured Streaming, actualiza un recuento por lotes y reanuda el flujo con su checkpoint.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 08-streaming/01-introduccion-streaming
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

| Fichero | Apartado del curso |
| --- | --- |
| [`avisos_lote.py`](avisos_lote.py) | Contar avisos en un lote |
| [`avisos_flujo.py`](avisos_flujo.py) | Contar avisos mientras llegan |
| [`avisos_show.py`](avisos_show.py) | Por qué show() no sirve con un flujo |
