# Creación de DataFrames

Crea DataFrames con createDataFrame desde tuplas, diccionarios y pandas, y decide el tipo de cada columna con un esquema explícito.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/01-creacion-dataframes
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`sin_esquema.py`](sin_esquema.py) | Sin esquema, Spark adivina |
| [`con_esquema.py`](con_esquema.py) | Con el esquema, decides tú |
| [`desde_pandas.py`](desde_pandas.py) | Desde pandas y de vuelta |
| [`fallo.py`](fallo.py) | Cuando una fila no encaja |
