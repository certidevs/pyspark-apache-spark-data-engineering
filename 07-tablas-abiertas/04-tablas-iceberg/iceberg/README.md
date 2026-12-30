# Iceberg, en su propio entorno

`preparar.py` copia esta carpeta a `brujula-spark/iceberg`. Tiene su propio `pyproject.toml` y su `uv.lock`, con la versión de Spark que admite Iceberg.

Necesita Java 21. Comprueba que todo está en orden antes de seguir:

```bash
uv sync
uv run comprobar.py
```
