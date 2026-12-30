# Window Functions en PySpark

Numera el último pedido de cada cliente, mide los días entre compras y calcula una suma móvil de siete días sin perder las filas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/04-window-functions
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`ultimo_pedido.py`](ultimo_pedido.py) | El último pedido de cada cliente |
| [`dias_entre.py`](dias_entre.py) | Días entre compras con lag |
| [`semana_movil.py`](semana_movil.py) | Siete días, no seis segundos |
| [`semana_intervalo.py`](semana_intervalo.py) | Siete días, no seis segundos |
| [`acumulado.py`](acumulado.py) | Contar filas o contar valores |
| [`last_sin_marco.py`](last_sin_marco.py) | last() sin marco no da el último |
| [`rank_empate.py`](rank_empate.py) | Empates: rank salta y dense_rank no |
| [`sin_particion.py`](sin_particion.py) | Una ventana sin partitionBy |
