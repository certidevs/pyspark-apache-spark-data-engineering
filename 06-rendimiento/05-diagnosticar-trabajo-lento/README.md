# Diagnosticar un trabajo lento

Guarda el registro de eventos de un programa de PySpark, ábrelo con el History Server cuando ya ha terminado y llega del trabajo lento al operador culpable.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 06-rendimiento/05-diagnosticar-trabajo-lento
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

El History Server tarda unos segundos en arrancar: ábrelo en `http://localhost:18080` antes de ejecutar `diagnosticar_api.py`.

| Fichero | Apartado del curso |
| --- | --- |
| [`diagnosticar.py`](diagnosticar.py) | Deja el registro antes de lanzar |
| [`diagnosticar_api.py`](diagnosticar_api.py) | Las mismas cifras sin navegador |
