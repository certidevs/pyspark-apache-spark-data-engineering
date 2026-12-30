# 3. DataFrames: creación, esquema y operaciones básicas

- [Creación de DataFrames](01-creacion-dataframes/): Crea DataFrames con createDataFrame desde tuplas, diccionarios y pandas, y decide el tipo de cada columna con un esquema explícito.
- [Esquemas y tipos de datos en PySpark](02-esquemas-tipos-datos/): Declara el esquema de pedidos y ventas con StructType y con la cadena corta, y elige el tipo de cada columna: decimal para el dinero y timestamp con zona para las fechas.
- [Lectura de datos en PySpark](03-lectura-datos/): Lee CSV, JSON, Parquet y ORC con spark.read sin que Spark adivine el esquema, y trata los modos PERMISSIVE, DROPMALFORMED y FAILFAST ante una fila rota.
- [Operaciones básicas con DataFrames](04-operaciones-basicas-dataframes/): Calcula el importe de cada línea de pedido con select, filter y withColumn, y compáralo con la columna importe de ventas.csv.
- [Errores de datos y modo ANSI](05-errores-ansi/): Provoca CAST_INVALID_INPUT, DIVIDE_BY_ZERO e INVALID_ARRAY_INDEX con el modo ANSI activo, y repara cada uno con try_cast, try_divide, try_element_at y get.
- [Agrupación y agregación de DataFrames](06-agrupacion-agregacion/): Agrega las ventas por canal y por categoría con groupBy, rollup y grouping_id, y compara countDistinct con approx_count_distinct sobre tres millones de filas.
- [Ordenación, conjuntos y operaciones de filas](07-ordenacion-conjuntos/): Ordena las ventas por importe con orderBy y limit, y combina DataFrames con union, unionByName y exceptAll sin mezclar columnas.
- [Pandas API on Spark](08-pandas-api/): Usa pyspark.pandas con la sintaxis de pandas sobre datos distribuidos, y sabe cuándo el código deja de ser pandas y hay que pasar a DataFrames.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): lectura de un CSV con separador propio; pedidos distintos y total por categoría.
