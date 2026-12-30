# Limpieza de un fichero con errores

Limpia exportacion_pedidos.csv de principio a fin en PySpark 4 midiendo cada paso, rellena categorías desde el catálogo y aparta con motivo las filas imposibles.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/08-limpieza-datos-sucios
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`limpieza_duplicados.py`](limpieza_duplicados.py) | El fallo: quitar repetidos solo por pedido |
| [`limpieza_completa.py`](limpieza_completa.py) | Arreglar lo conocido y apartar lo imposible con motivo |
