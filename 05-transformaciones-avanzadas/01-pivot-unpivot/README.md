# Pivot y Unpivot en PySpark

Convierte meses en columnas con pivot y devuelve la tabla a filas con unpivot en PySpark 4, controlando trabajos, totales perdidos y nulos.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/01-pivot-unpivot
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`pivot_meses.py`](pivot_meses.py) | Pasar meses a columnas con pivot |
| [`pivot_falta_mes.py`](pivot_falta_mes.py) | El fallo: un mes fuera de la lista desaparece |
| [`pivot_nulos.py`](pivot_nulos.py) | Nulos en los cruces vacíos |
| [`unpivot_meses.py`](unpivot_meses.py) | Volver a formato largo con unpivot |
