# Cargas repetibles con MERGE

Ejecuta la carga de los 6.273 pedidos de Brújula dos veces con append y después con MERGE, y comprueba en el historial que la segunda vez no cambia nada.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 07-tablas-abiertas/03-cargas-incrementales-merge
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`merge_repetir.py`](merge_repetir.py) | `append` dos veces: 12.546 pedidos |
| [`merge_duplicados.py`](merge_duplicados.py) | El fallo: dos filas de origen para el mismo pedido |
| [`merge_scd2.py`](merge_scd2.py) | Guardar la historia: `desde` y `hasta` |
