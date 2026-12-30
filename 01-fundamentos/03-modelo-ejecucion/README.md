# Modelo de ejecución de Spark

Comprueba que Spark no calcula nada hasta que se lo pides y sigue en la interfaz los trabajos, las etapas y las tareas de una consulta.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 01-fundamentos/03-modelo-ejecucion
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

`modelo_ejecucion.py` espera a que pulses Intro para que puedas mirar Spark UI.

| Fichero | Apartado del curso |
| --- | --- |
| [`modelo_ejecucion.py`](modelo_ejecucion.py) | Comprobar que nada se ejecuta |
| [`plan.py`](plan.py) | Por qué espera Spark |
| [`division_cero.py`](division_cero.py) | El error sale cuando pides el resultado |
