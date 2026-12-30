# 2. Instalación y entorno de trabajo

- [Instalación de PySpark con pip, conda y Docker](01-instalacion/): Prepara Java y Python, instala PySpark con uv y corrige los fallos de intérprete, JAVA_HOME y pandas que impiden arrancarlo.
- [SparkSession: creación y configuración](02-sparksession/): Crea una SparkSession local y distingue la configuración SQL que cambia en marcha de la configuración del motor que se fija al arrancar.
- [Spark UI: diagnóstico y monitorización](03-spark-ui/): Sigue un trabajo desde Jobs hasta sus etapas y tareas, localiza una partición sesgada y comprueba la caché y el plan SQL en Spark UI.
- [PySpark en Jupyter, Databricks y Google Colab](04-jupyter-databricks/): Ejecuta una consulta de ventas en un cuaderno local o en Jupyter con Docker, y distingue esos entornos de Databricks Free Edition y Google Colab.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): una sesión con tu configuración; vistas aisladas con newSession.
