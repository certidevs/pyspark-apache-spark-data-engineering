# PySpark en Jupyter, Databricks y Google Colab

Ejecuta una consulta de ventas en un cuaderno local o en Jupyter con Docker, y distingue esos entornos de Databricks Free Edition y Google Colab.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 02-instalacion-entorno/04-jupyter-databricks
cd brujula-spark
```

Abre `ventas_por_canal.ipynb` con VS Code y elige el Python de `.venv`. También puedes ejecutarlo entero desde la terminal:

```bash
uv run jupyter nbconvert --to notebook --execute --stdout ventas_por_canal.ipynb > salida.ipynb
```

| Fichero | Apartado del curso |
| --- | --- |
| [`ventas_por_canal.ipynb`](ventas_por_canal.ipynb) | Todo el cuaderno de la lección |
