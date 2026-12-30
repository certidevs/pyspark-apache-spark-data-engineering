# SparkSession: creación y configuración

Crea una SparkSession local y distingue la configuración SQL que cambia en marcha de la configuración del motor que se fija al arrancar.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 02-instalacion-entorno/02-sparksession
cd brujula-spark
```

Después, ejecuta cada programa con `uv run nombre.py`, en el orden de la tabla.

| Fichero | Apartado del curso |
| --- | --- |
| [`sesion.py`](sesion.py) | Crea la sesión |
| [`sesion-configuracion.py`](sesion-configuracion.py) | Configura el arranque y los cambios en marcha |
| [`sesion-nueva.py`](sesion-nueva.py) | Abre una segunda sesión |
| [`reutilizar.py`](reutilizar.py) | Reutiliza la sesión activa |
