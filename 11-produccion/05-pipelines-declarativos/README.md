# Pipelines declarativos

Declara la exportación, los pedidos limpios y las ventas mensuales de Brújula, y comprueba el grafo antes de ejecutarlo.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 11-produccion/05-pipelines-declarativos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

La segunda orden, `uv run python crear_pipelines.py`, hace los `init`, `mkdir`, `cp` y `rm` de la lección, porque el código de las tablas ya está copiado.

`spark-pipelines` necesita libre el puerto 15002, el mismo de Spark Connect. Si sale `Failed to bind to address`, vuelve a la lección de Spark Connect y para su servidor.

| Fichero | Apartado del curso |
| --- | --- |
| [`crear_pipelines.py`](crear_pipelines.py) | Prepara los dos proyectos de una vez |
| [`brujula_pipeline/transformations/brujula.py`](brujula_pipeline/transformations/brujula.py) | Tres tablas, un grafo |
| [`brujula_pipeline/consultar.py`](brujula_pipeline/consultar.py) | Ejecutar y comparar con el programa manual |
| [`brujula_pipeline/manual.py`](brujula_pipeline/manual.py) | Ejecutar y comparar con el programa manual |
| [`cdc_pipeline/transformations/cdc.py`](cdc_pipeline/transformations/cdc.py) | Auto CDC y la alternativa MERGE |
| [`merge.py`](merge.py) | Auto CDC y la alternativa MERGE |

Fallan a propósito, porque la lección enseña ese error:

- El segundo `dry-run`, con `canal_eq` en el `groupBy`: `UNRESOLVED_COLUMN.WITH_SUGGESTION`
- `cdc_pipeline`: `AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE`, una tabla Parquet no admite esas operaciones
