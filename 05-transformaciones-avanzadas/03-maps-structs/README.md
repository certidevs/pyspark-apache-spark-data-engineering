# Maps y Structs en PySpark

Agrupa campos fijos en StructType y atributos variables en MapType en PySpark 4, modifícalos con withField y evita nulos silenciosos con from_json.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 05-transformaciones-avanzadas/03-maps-structs
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`structs_campos.py`](structs_campos.py) | Guardar y cambiar campos fijos con struct |
| [`mapas_atributos.py`](mapas_atributos.py) | Atributos variables con map y claves que faltan |
| [`struct_json.py`](struct_json.py) | De struct a JSON y el fallo del esquema mal escrito |
