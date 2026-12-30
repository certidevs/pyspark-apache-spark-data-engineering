# Datos sesgados

Un solo cliente reúne ocho de cada diez facturas y una tarea tarda mucho más que las demás. Mide el sesgo, arréglalo y comprueba que no pierdes filas.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 06-rendimiento/03-sesgo-datos
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

`sesgo.py` espera a que pulses Intro para que puedas mirar Spark UI.

| Fichero | Apartado del curso |
| --- | --- |
| [`sesgo_comun.py`](sesgo_comun.py) | Una partición se lleva casi todo |
| [`sesgo.py`](sesgo.py) | Una partición se lleva casi todo |
| [`sesgo_aqe.py`](sesgo_aqe.py) | Cuándo AQE lo parte solo |
| [`sesgo_salting.py`](sesgo_salting.py) | Salting: repartir la clave caliente |
| [`sesgo_variantes.py`](sesgo_variantes.py) | Cuál conviene |
| [`sesgo_nulos.py`](sesgo_nulos.py) | Las claves nulas |
