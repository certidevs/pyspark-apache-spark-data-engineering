# Funciones de fecha y tiempo en PySpark

Convierte fechas en varios formatos con try_to_date, maneja la zona horaria Europe/Madrid sin perder una hora y calcula plazos y semanas en PySpark 4.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/05-funciones-fecha
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`fechas_exportacion.py`](fechas_exportacion.py) | Leer dos formatos de fecha sin perder filas |
| [`fechas_error_formato.py`](fechas_error_formato.py) | El fallo con to_date y la trampa de YYYY |
| [`fechas_zonas.py`](fechas_zonas.py) | El error de una hora y el cambio de día por zona horaria |
| [`fechas_calculos.py`](fechas_calculos.py) | Sumar meses, truncar semanas y contar días |

Falla a propósito, porque la lección enseña ese error:

- `fechas_error_formato.py`: `CANNOT_PARSE_TIMESTAMP`, hay fechas con otro formato
