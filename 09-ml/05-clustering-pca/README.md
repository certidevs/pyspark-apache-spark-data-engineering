# Clustering y PCA con MLlib en PySpark

Segmenta los 874 clientes de Brújula por recencia, frecuencia e importe con KMeans y evalúa los grupos con la silueta. Aprende a escalar antes de agrupar, a reducir las tres variables a una con PCA y a no confundir el número de un grupo con su significado.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/05-clustering-pca
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`segmentar.py`](segmentar.py) | Tres variables por cliente: recencia, frecuencia e importe |
| [`sin_escalar.py`](sin_escalar.py) | Sin escalar, manda el importe |
| [`pca.py`](pca.py) | PCA: tres variables en una |
| [`semilla.py`](semilla.py) | La semilla renumera los grupos |
| [`gaussian_mixture.py`](gaussian_mixture.py) | Clientes entre dos grupos: GaussianMixture |
