# 11. Producción

- [Testing de aplicaciones PySpark](01-testing/): Prueba la limpieza de la exportación de Brújula con cinco filas, una sesión compartida y comparaciones que detectan cambios reales.
- [Calidad de datos: publicar o parar](02-calidad-datos/): Mide una carga con Observation, escríbela en una tabla de espera y decide si publicarla o detenerla antes de cambiar lo que lee Brújula.
- [Spark Connect: conexión remota cliente-servidor](03-spark-connect/): Arranca Spark Connect desde el proyecto de Brújula y conecta un cliente ligero sin Java para comprobar qué ocurre cuando cliente y servidor no comparten ficheros ni sesión.
- [spark-submit y despliegue en producción](04-spark-submit-despliegue/): Ejecuta la carga de Brújula con spark-submit, comprueba los códigos de salida y lee un SparkApplication sin desplegarlo.
- [Pipelines declarativos](05-pipelines-declarativos/): Declara la exportación, los pedidos limpios y las ventas mensuales de Brújula, y comprueba el grafo antes de ejecutarlo.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): una transformación con pruebas; medir la calidad con Observation.
