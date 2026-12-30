# Esqueleto de aplicación

Una aplicación pequeña con las piezas de una grande: lee un CSV por el nombre de sus columnas, convierte los tipos, descarta lo que no vale y guarda en Parquet. Al acabar dice cuántas filas ha descartado.

Cambia `COLUMNAS` y `limpiar` por las de tus datos. Para probarla con las ventas de Brújula, desde la carpeta del repositorio:

```bash
uv run python datos/descargar.py
uv run python plantillas/esqueleto-aplicacion/app.py
```

`ENTRADA` y `SALIDA` son variables de entorno, así que el mismo programa sirve en tu equipo y en un servidor.

Pruebas: `uv run pytest plantillas/esqueleto-aplicacion`.
