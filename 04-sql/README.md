# 4. Spark SQL

- [Vistas temporales y Spark SQL](01-vistas-temporales-sql/): Registra pedidos y líneas como vistas temporales y saca las ventas por mes con SQL, con la misma consulta en DataFrames y un PIVOT por canal.
- [SQL con parámetros, tuberías y QUALIFY](02-sql-parametros-pipe/): Deja de montar consultas con f-strings: usa marcadores con args, tuberías con |>, QUALIFY para el último pedido y GROUP BY ALL.
- [Joins en PySpark](03-joins/): Cuenta filas antes y después de unir pedidos, líneas y clientes, encuentra los clientes sin compras y controla cuándo Spark difunde una tabla.
- [Window Functions en PySpark](04-window-functions/): Numera el último pedido de cada cliente, mide los días entre compras y calcula una suma móvil de siete días sin perder las filas.
- [UDFs y Pandas UDFs en PySpark](05-udfs/): Valida un dígito de control con una función SQL y con tres tipos de UDF de Python, mide lo que cuesta salir de Java y evita los fallos de tipo y de nulos.
- [Funciones de pandas por grupos](06-pandas-por-grupos/): Ajusta una recta a las ventas mensuales de cada producto con applyInPandas y decide cuándo basta una agregación o una función de Spark.
- [Optimizador Catalyst y explain()](07-catalyst-optimizer/): Lee el plan físico de un join con filtro: qué columnas lee, qué filtros baja, qué join elige y dónde mueve datos.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): productos del catálogo que nunca se venden; cambio respecto al día anterior.
