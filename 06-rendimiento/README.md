# 6. Rendimiento

- [Particionamiento en PySpark](01-particionamiento/): Cuenta particiones con spark_partition_id, mide cuántas conviene tener en un shuffle y escribe Parquet por anio y mes para leer solo un mes.
- [Variables broadcast y accumulators](02-broadcast-accumulators/): Une tres millones de filas con un catálogo de 36 productos sin repartir la tabla grande, fuerza un broadcast que no cabe y cuenta filas sin fiarte del accumulator.
- [Datos sesgados](03-sesgo-datos/): Un solo cliente reúne ocho de cada diez facturas y una tarea tarda mucho más que las demás. Mide el sesgo, arréglalo y comprueba que no pierdes filas.
- [Optimización del rendimiento en PySpark](04-optimizacion-rendimiento/): Un informe lento sobre tres millones de líneas y cuatro cambios medidos uno a uno: filtrar antes, quitar un shuffle, difundir la tabla pequeña y usar la caché.
- [Diagnosticar un trabajo lento](05-diagnosticar-trabajo-lento/): Guarda el registro de eventos de un programa de PySpark, ábrelo con el History Server cuando ya ha terminado y llega del trabajo lento al operador culpable.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): join con una tabla pequeña difundida; detectar una clave dominante y repartirla.
