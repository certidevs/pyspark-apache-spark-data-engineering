# Lectura de datos en PySpark

Lee CSV, JSON, Parquet y ORC con spark.read sin que Spark adivine el esquema, y trata los modos PERMISSIVE, DROPMALFORMED y FAILFAST ante una fila rota.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/03-lectura-datos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`inferir.py`](inferir.py) | Declarar el esquema evita inferir tipos |
| [`modos.py`](modos.py) | Elegir qué hacer con una fila rota |
| [`parquet.py`](parquet.py) | Parquet guarda los tipos y sus estadísticas |
| [`formatos.py`](formatos.py) | Leer JSON, ORC y XML |
| [`comprimir.py`](comprimir.py) | Repartir archivos comprimidos |
