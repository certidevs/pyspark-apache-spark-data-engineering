# Optimizador Catalyst y explain()

Lee el plan físico de un join con filtro: qué columnas lee, qué filtros baja, qué join elige y dónde mueve datos.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/07-catalyst-optimizer
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`plan_join.py`](plan_join.py) | El árbol del plan |
| [`plan_final.py`](plan_final.py) | El plan cambia al ejecutar |
| [`umbral_broadcast.py`](umbral_broadcast.py) | El umbral de broadcast decide el join |
| [`udf_filtro.py`](udf_filtro.py) | Una UDF tapa la vista al optimizador |
