# Instalación de PySpark con pip, conda y Docker

Prepara Java y Python, instala PySpark con uv y corrige los fallos de intérprete, JAVA_HOME y pandas que impiden arrancarlo.

En esta lección creas un proyecto desde cero. Sigue las órdenes de [`ordenes.sh`](ordenes.sh) en una carpeta tuya, fuera de este repositorio.

| Fichero | Apartado del curso |
| --- | --- |
| [`hola.py`](hola.py) | Arranca una aplicación |
| [`quien.py`](quien.py) | Corrige el Python de los workers |
| [`comprobar_pandas.py`](comprobar_pandas.py) | Mantén pandas en una versión compatible |

Fallan a propósito, porque la lección enseña ese error:

- `quien.py` con el Python de `.venv`: Spark lanza los *workers* con otra versión de Python
- `hola.py` con un `JAVA_HOME` que no existe
- `comprobar_pandas.py` con pandas 3: `ImportError`, `pyspark.pandas` todavía no lo admite
