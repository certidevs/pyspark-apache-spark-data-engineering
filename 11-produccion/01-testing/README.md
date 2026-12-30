# Testing de aplicaciones PySpark

Prueba la limpieza de la exportación de Brújula con cinco filas, una sesión compartida y comparaciones que detectan cambios reales.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 11-produccion/01-testing
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`limpieza.py`](limpieza.py) | La limpieza como función |
| [`test_limpieza.py`](test_limpieza.py) | Cinco filas que cubren los casos |
| [`conftest.py`](conftest.py) | Una sesión compartida |
| [`demostracion.py`](demostracion.py) | La comparación también puede mentir |
| [`esquema.py`](esquema.py) | El esquema necesita otra mirada |
| [`ejecutar_limpieza.py`](ejecutar_limpieza.py) | El fichero real deja ver el cuadre |
