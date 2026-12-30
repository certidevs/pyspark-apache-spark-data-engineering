# Errores de datos y modo ANSI

Provoca CAST_INVALID_INPUT, DIVIDE_BY_ZERO e INVALID_ARRAY_INDEX con el modo ANSI activo, y repara cada uno con try_cast, try_divide, try_element_at y get.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 03-dataframes/05-errores-ansi
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`errores.py`](errores.py) | Leer el error antes de corregirlo |
| [`seguras.py`](seguras.py) | Convertir sin perder de vista los datos |
| [`get.py`](get.py) | Índices que empiezan en cero o uno |
| [`sin_ansi.py`](sin_ansi.py) | Un agregado puede ocultar una conversión fallida |
