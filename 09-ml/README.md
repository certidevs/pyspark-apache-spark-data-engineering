# 9. Machine learning con MLlib

- [Pipelines de MLlib en PySpark](01-pipelines-ml/): Construye un Pipeline de MLlib que predice si un cliente de Brújula vuelve a comprar en 90 días, con el escalado dentro del entrenamiento y el modelo guardado para predecir después.
- [Feature Engineering con MLlib](02-feature-engineering/): Convierte los pedidos de cada cliente en variables para el modelo de Brújula: días desde la última compra, número de pedidos, gasto y canal habitual, siempre antes de la fecha de corte. Compara OneHotEncoder y TargetEncoder para la ciudad y mira el vector de una fila posición a posición.
- [Clasificación con MLlib en PySpark](03-clasificacion/): Compara regresión logística, bosque aleatorio, GBT, NaiveBayes y un árbol suelto sobre los clientes de Brújula que vuelven, frente a la referencia de decir siempre la clase más frecuente, y mira la matriz de confusión en clientes.
- [Regresión con MLlib en PySpark](04-regresion/): Predice cuánto gastará un cliente de Brújula en el trimestre siguiente con regresión lineal y bosque aleatorio, frente a predecir la media y frente a repetir su gasto anterior, en euros con RMSE y MAE.
- [Clustering y PCA con MLlib en PySpark](05-clustering-pca/): Segmenta los 874 clientes de Brújula por recencia, frecuencia e importe con KMeans y evalúa los grupos con la silueta. Aprende a escalar antes de agrupar, a reducir las tres variables a una con PCA y a no confundir el número de un grupo con su significado.
- [Evaluación y ajuste de modelos](06-evaluacion-tuning/): Elige el modelo de "¿vuelve el cliente?" sin hacer trampas: separa la prueba antes de ajustar nada, cuenta los entrenamientos de la rejilla antes de lanzarla, compara familias junto a la variación entre pliegues y mide la prueba una sola vez.
- [Sistemas de recomendación con ALS](07-sistemas-recomendacion/): Recomienda productos de Brújula con ALS sobre las opiniones de los clientes. Con una media de 2,62 opiniones por usuario, ALS da un RMSE mayor que el modelo que siempre predice la media. En MovieLens, con unas 165 opiniones por usuario, ALS mejora esa referencia. También verás cómo ofrecer una lista de más vendidos a quien no tiene historial y cómo usar las compras como datos implícitos.
- [Integración con scikit-learn, PyTorch y XGBoost](08-integraciones-ml/): Cuándo entrena Spark y cuándo solo reparte. Un modelo de scikit-learn ya entrenado puntúa dos millones de filas con pandas_udf, un modelo por canal con applyInPandas y XGBoost sobre Spark con su early stopping. PyTorch solo reparte si el código usa torch.distributed.

Para repasar y practicar:

- [Chuleta](chuleta.md): lo que más se usa del módulo, con ejemplos que funcionan.
- [Prácticas](practicas/): un pipeline de clasificación; dos grupos claramente separados.
