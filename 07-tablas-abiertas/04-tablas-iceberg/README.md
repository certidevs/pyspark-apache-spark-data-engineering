# Tablas Iceberg con PySpark

Crea los pedidos de Brújula en una tabla Iceberg particionada por mes sin columna de mes, hace un MERGE, renombra una columna y vuelve a una snapshot anterior.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 07-tablas-abiertas/04-tablas-iceberg
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una. Ya incluyen entrar en `brujula-spark`.

Iceberg todavía va con una versión anterior de Spark. Por eso tiene su propio proyecto en `iceberg/` y necesita Java 21: con Java 25 ni arranca.

| Fichero | Apartado del curso |
| --- | --- |
| [`iceberg_en_43.py`](iceberg_en_43.py) | Por qué Iceberg va en su propio entorno |
| [`iceberg/comprobar.py`](iceberg/comprobar.py) | Por qué Iceberg va en su propio entorno |
| [`iceberg/pyproject.toml`](iceberg/pyproject.toml) | Por qué Iceberg va en su propio entorno |
| [`iceberg/iceberg_pedidos.py`](iceberg/iceberg_pedidos.py) | Particionar por el mes sin columna de mes |
| [`iceberg/iceberg_merge.py`](iceberg/iceberg_merge.py) | `MERGE`, renombrar y volver atrás |
| [`iceberg/iceberg_dia.py`](iceberg/iceberg_dia.py) | La trampa de particionar por día |
