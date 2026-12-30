"""La API del almacén de Brújula: las existencias de cada producto, de diez en diez.

    uv run almacen.py              http://localhost:8765/existencias?pagina=1
    uv run almacen.py --averia     la página 3 contesta 503 las dos primeras veces

Se para con Ctrl+C.
"""
import csv
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PUERTO = 8765
POR_PAGINA = 10

with (Path(__file__).resolve().parent / "datos/productos.csv").open(encoding="utf-8") as f:
    EXISTENCIAS = [
        {"producto_id": int(x["producto_id"]), "existencias": int(x["producto_id"]) * 37 % 121, "actualizado": "2025-12-31T20:00:00+01:00"}
        for x in csv.DictReader(f)
    ]
PAGINAS = -(-len(EXISTENCIAS) // POR_PAGINA)
fallos_pendientes = 2 if "--averia" in sys.argv else 0


class Almacen(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        global fallos_pendientes
        url = urlparse(self.path)
        pagina = parse_qs(url.query).get("pagina", ["1"])[0]
        if url.path != "/existencias" or not pagina.isdigit() or not 1 <= int(pagina) <= PAGINAS:
            return self.contesta(404, {"error": f"Pide /existencias?pagina=N, con N de 1 a {PAGINAS}"})
        if pagina == "3" and fallos_pendientes:
            fallos_pendientes -= 1
            return self.contesta(503, {"error": "El almacén está ocupado. Vuelve a intentarlo."})
        n = int(pagina)
        self.contesta(200, {"pagina": n, "paginas": PAGINAS, "productos": EXISTENCIAS[(n - 1) * POR_PAGINA : n * POR_PAGINA]})

    def contesta(self, estado: int, cuerpo: dict) -> None:
        datos = json.dumps(cuerpo, ensure_ascii=False).encode()
        self.send_response(estado)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(datos)))
        self.end_headers()
        self.wfile.write(datos)


print(f"Almacén en http://localhost:{PUERTO}/existencias?pagina=1 ({PAGINAS} páginas)")
try:
    ThreadingHTTPServer(("127.0.0.1", PUERTO), Almacen).serve_forever()
except KeyboardInterrupt:
    print("Almacén cerrado")
