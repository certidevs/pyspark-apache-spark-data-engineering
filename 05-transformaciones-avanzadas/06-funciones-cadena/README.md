# Funciones de cadena de texto en PySpark

Unifica ciudades escritas de cuatro formas, convierte importes con coma y euro a decimal, evita el nulo de concat y cuenta bien regexp_extract en PySpark 4.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/06-funciones-cadena
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`cadenas_limpieza.py`](cadenas_limpieza.py) | Unificar ciudades e importes en formato español |
| [`cadenas_concat.py`](cadenas_concat.py) | Tres errores frecuentes: replace, substr y concat |
| [`cadenas_regex.py`](cadenas_regex.py) | Extraer patrones y el engaño de regexp_extract |
