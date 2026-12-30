# 7. Tablas abiertas y cargas

- [Escritura de datos en PySpark](01-escritura-datos/): Escribe las ventas de Brújula en Parquet particionado por año y mes y corrige un mes sin borrar los otros veintitrés.
- [Delta Lake con PySpark](02-delta-lake/): Corta una escritura de Parquet y de Delta a mitad y comprueba qué queda: el registro de Delta conserva la tabla, su historial y la posibilidad de volver atrás.
- [Cargas repetibles con MERGE](03-cargas-incrementales-merge/): Ejecuta la carga de los 6.273 pedidos de Brújula dos veces con append y después con MERGE, y comprueba en el historial que la segunda vez no cambia nada.
- [Tablas Iceberg con PySpark](04-tablas-iceberg/): Crea los pedidos de Brújula en una tabla Iceberg particionada por mes sin columna de mes, hace un MERGE, renombra una columna y vuelve a una snapshot anterior.
- [Una API como fuente de datos](05-fuente-datos-python/): Lee las existencias del almacén de Brújula, servidas por una API en cuatro páginas, primero con un bucle en el driver y después como una DataSource propia repartida en cuatro particiones.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): corregir un mes sin borrar los demás; una carga Delta que puedes repetir.
