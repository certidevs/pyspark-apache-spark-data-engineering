# Spark Connect: conexión remota cliente-servidor

Arranca Spark Connect desde el proyecto de Brújula y conecta un cliente ligero sin Java para comprobar qué ocurre cuando cliente y servidor no comparten ficheros ni sesión.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 11-produccion/03-spark-connect
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

Son dos terminales: el servidor, en `brujula-spark`, y el cliente, en `connect-cliente`, una carpeta que crean las órdenes de la lección y que no necesita Java.

Acaba siempre con `uv run python parar.py`. Si preparas otra lección con el servidor abierto, el puerto 15002 sigue ocupado y los pipelines declarativos, que lo usan, no arrancan.

| Fichero | Apartado del curso |
| --- | --- |
| [`servidor.py`](servidor.py) | Dos proyectos, dos trabajos |
| [`cliente.py`](cliente.py) | Un cliente sin Java |
| [`parar.py`](parar.py) | Detener el servidor por su PID |
