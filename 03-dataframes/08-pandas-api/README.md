# Pandas API on Spark

Usa pyspark.pandas con la sintaxis de pandas sobre datos distribuidos, y sabe cuándo el código deja de ser pandas y hay que pasar a DataFrames.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/08-pandas-api
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`con_pandas.py`](con_pandas.py) | El mismo cálculo, dos sintaxis |
| [`con_ps.py`](con_ps.py) | El mismo cálculo, dos sintaxis |
| [`fallo.py`](fallo.py) | El fallo: `drop` no acepta `inplace` |
| [`suma.py`](suma.py) | Sumar dos DataFrames distintos es un join |
| [`division.py`](division.py) | Dividir por cero da `inf`, no un error |
| [`grafico.py`](grafico.py) | El gráfico usa plotly |
