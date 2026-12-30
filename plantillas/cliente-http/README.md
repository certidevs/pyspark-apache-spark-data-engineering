# Cliente HTTP con reintentos

Lee una API y devuelve su JSON. Si el servidor falla o la red se corta, espera y vuelve a intentarlo. Un error tuyo, como un 404, no se repite: avisa a la primera.

```python
from cliente import ClienteHTTP

cliente = ClienteHTTP(reintentos=3, espera=0.5)
pagina = cliente.obtener("http://localhost:8765/existencias?pagina=1")
```

Esa dirección es la API de existencias del curso: arráncala con `uv run almacen.py` dentro de `brujula-spark`. Con `--averia` verás los reintentos.

Pruebas, sin red: `uv run pytest plantillas/cliente-http`.
