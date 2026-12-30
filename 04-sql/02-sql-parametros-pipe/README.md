# SQL con parámetros, tuberías y QUALIFY

Deja de montar consultas con f-strings: usa marcadores con args, tuberías con |>, QUALIFY para el último pedido y GROUP BY ALL.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/02-sql-parametros-pipe
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`fstring.py`](fstring.py) | Una f-string que falla de dos maneras |
| [`parametros.py`](parametros.py) | Marcadores con args |
| [`pipe.py`](pipe.py) | La misma consulta, leída de arriba abajo |
| [`qualify.py`](qualify.py) | El último pedido de cada cliente con QUALIFY |
| [`group_by_all.py`](group_by_all.py) | Agrupar sin repetir la lista |

Falla a propósito, porque la lección enseña ese error:

- `fstring.py`: `PARSE_SYNTAX_ERROR`, el apóstrofo de L'Hospitalet rompe la consulta
