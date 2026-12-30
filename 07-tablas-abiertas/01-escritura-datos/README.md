# Escritura de datos en PySpark

Escribe las ventas de Brújula en Parquet particionado por año y mes y corrige un mes sin borrar los otros veintitrés.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 07-tablas-abiertas/01-escritura-datos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

`jdbc.py` necesita una base de datos PostgreSQL tuya, su driver y la contraseña en la variable `DB_PASSWORD`. No lo pruebes con una base de datos de producción.

| Fichero | Apartado del curso |
| --- | --- |
| [`escribir_ventas.py`](escribir_ventas.py) | Escribir las ventas en Parquet |
| [`correccion.py`](correccion.py) | Sobrescribir un mes sin borrar los demás |
| [`fallos.py`](fallos.py) | Los modos cuando la carpeta ya existe |
| [`jdbc.py`](jdbc.py) | Escribir en una base de datos con JDBC |
