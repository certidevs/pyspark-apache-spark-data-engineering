# JSON cambiante con VARIANT

Lee eventos JSON con campos distintos y tipos mezclados usando VARIANT en Spark 4, consulta rutas seguras con try_variant_get y guarda el resultado en Parquet.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/04-json-variant
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`variant_inferido.py`](variant_inferido.py) | Qué se pierde al deducir el esquema |
| [`variant_leer.py`](variant_leer.py) | Leer con singleVariantColumn y descubrir formas |
| [`variant_error.py`](variant_error.py) | El fallo: convertir un objeto a número detiene el programa |
| [`variant_seguro.py`](variant_seguro.py) | Leer sin caer, abrir las compras y guardar en Parquet |

Falla a propósito, porque la lección enseña ese error:

- `variant_error.py`: `INVALID_VARIANT_CAST`, un objeto no se convierte en número
