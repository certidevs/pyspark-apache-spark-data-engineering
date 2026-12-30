# Chuleta de instalación y entorno

## Preparar un proyecto

```bash
java -version                            # 17 o posterior
uv init --bare --python 3.12
uv python pin 3.12
uv add "pyspark[sql]" "pandas<3"
uv run python hola.py
```

Las comillas de `"pyspark[sql]"` hacen falta en macOS: sin ellas, zsh toma los corchetes por un patrón.

## La sesión

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("ventas")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.conf.set("spark.sql.shuffle.partitions", "8")   # se puede cambiar en marcha
print(spark.version, spark.sparkContext.uiWebUrl)
otra = spark.newSession()                              # mismas máquinas, vistas y ajustes propios
spark.stop()                                           # cierra el contexto, también para la otra
```

`getOrCreate()` devuelve la sesión que ya esté abierta. En un cuaderno, los cambios de `builder` que afecten al arranque necesitan antes `spark.stop()`.

## La interfaz web

| Pestaña | Para qué |
|---|---|
| Jobs | Encontrar el trabajo que lanzó cada acción |
| Stages | Comparar la tarea más lenta con la mediana |
| Storage | Ver qué hay en caché y cuánto ocupa |
| SQL / DataFrame | Leer el plan con las filas reales de cada operador |
| Executors | Memoria, tareas y errores por proceso |

Está en `http://localhost:4040` mientras el programa sigue abierto. Si el puerto está ocupado, Spark prueba con el siguiente.

## Dónde trabajar

| Sitio | Cuándo |
|---|---|
| Tu equipo con uv | Aprender, probar y ejecutar las pruebas |
| Docker con Jupyter | No quieres instalar Java |
| Databricks Free Edition o Colab | Trabajar en el navegador |

## Si algo falla

| Lo que ves | Qué hacer |
|---|---|
| `JAVA_GATEWAY_EXITED` | Instala Java o corrige `JAVA_HOME` |
| `PYTHON_VERSION_MISMATCH` | Lanza el programa con `uv run python`: driver y workers usarán el mismo Python |
| `CANNOT_MODIFY_CONFIG` | Ese ajuste solo se puede poner antes de crear la sesión |
| `import pyspark` falla en el cuaderno | Elige el kernel del entorno del proyecto |
