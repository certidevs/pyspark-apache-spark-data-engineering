# UDFs y Pandas UDFs en PySpark

Valida un dígito de control con una función SQL y con tres tipos de UDF de Python, mide lo que cuesta salir de Java y evita los fallos de tipo y de nulos.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 04-sql/05-udfs
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`digito_sql.py`](digito_sql.py) | Primero, una función SQL |
| [`digito_python.py`](digito_python.py) | Cuando la regla ya está en Python |
| [`coste_udf.py`](coste_udf.py) | Lo que cuesta salir de Java |
| [`udf_tipo.py`](udf_tipo.py) | El tipo equivocado no siempre avisa |
| [`udf_nulo.py`](udf_nulo.py) | Los nulos los gestionas tú |
| [`udf_sql.py`](udf_sql.py) | Desde SQL y con varias filas de salida |
| [`udtf.py`](udtf.py) | Desde SQL y con varias filas de salida |

Falla a propósito, porque la lección enseña ese error:

- `udf_nulo.py`: `TypeError`, la función recibe un nulo
