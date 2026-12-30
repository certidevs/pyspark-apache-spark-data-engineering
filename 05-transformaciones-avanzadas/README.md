# 5. Transformaciones avanzadas

- [Pivot y Unpivot en PySpark](01-pivot-unpivot/): Convierte meses en columnas con pivot y devuelve la tabla a filas con unpivot en PySpark 4, controlando trabajos, totales perdidos y nulos.
- [Arrays y explode en PySpark](02-arrays-explode/): Agrupa las líneas de un pedido en un array, transforma sus elementos sin abrirlo y evita perder filas o multiplicar totales al usar explode.
- [Maps y Structs en PySpark](03-maps-structs/): Agrupa campos fijos en StructType y atributos variables en MapType en PySpark 4, modifícalos con withField y evita nulos silenciosos con from_json.
- [JSON cambiante con VARIANT](04-json-variant/): Lee eventos JSON con campos distintos y tipos mezclados usando VARIANT en Spark 4, consulta rutas seguras con try_variant_get y guarda el resultado en Parquet.
- [Funciones de fecha y tiempo en PySpark](05-funciones-fecha/): Convierte fechas en varios formatos con try_to_date, maneja la zona horaria Europe/Madrid sin perder una hora y calcula plazos y semanas en PySpark 4.
- [Funciones de cadena de texto en PySpark](06-funciones-cadena/): Unifica ciudades escritas de cuatro formas, convierte importes con coma y euro a decimal, evita el nulo de concat y cuenta bien regexp_extract en PySpark 4.
- [Nulos y condicionales en PySpark](07-nulos-condicionales/): Analiza las 62 filas sin ciudad en Brújula, entiende la lógica de tres valores, cruza nulos con eqNullSafe y usa when, otherwise, coalesce y nullif en PySpark 4.
- [Limpieza de un fichero con errores](08-limpieza-datos-sucios/): Limpia exportacion_pedidos.csv de principio a fin en PySpark 4 midiendo cada paso, rellena categorías desde el catálogo y aparta con motivo las filas imposibles.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): limpieza de una exportación con errores; atributos de un mapa convertidos en filas.
