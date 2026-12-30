"""Prueba de datos/descargar.py con un ZIP de mentira."""

import io
import sys
import time
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "datos"))
import descargar  # noqa: E402


class Respuesta:
    def __init__(self, contenido: bytes) -> None:
        self.contenido = contenido

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def raise_for_status(self) -> None:
        pass

    def iter_content(self, chunk_size: int):
        yield self.contenido


def test_los_ficheros_del_flujo_conservan_el_orden_de_sus_fechas(tmp_path, monkeypatch):
    contenido = io.BytesIO()
    minutos = {f"flujo/pedidos/pedidos-{n:02}.jsonl": n for n in (3, 1, 2)}
    with zipfile.ZipFile(contenido, "w") as archivo:
        for nombre, minuto in minutos.items():
            archivo.writestr(zipfile.ZipInfo(descargar.PREFIJO + nombre, (2026, 1, 1, 0, minuto, 0)), nombre)
    monkeypatch.setattr(descargar, "AQUI", tmp_path / "datos")
    monkeypatch.setattr(descargar.requests, "get", lambda *_, **__: Respuesta(contenido.getvalue()))

    descargar.copiar_zip("https://ejemplo.test/datos.zip", tmp_path / "datos.zip", descargar.PREFIJO, list(minutos))

    bajados = sorted((tmp_path / "datos/flujo/pedidos").iterdir(), key=lambda f: f.stat().st_mtime)
    assert [f.name for f in bajados] == ["pedidos-01.jsonl", "pedidos-02.jsonl", "pedidos-03.jsonl"]
    assert time.localtime(bajados[0].stat().st_mtime)[:5] == (2026, 1, 1, 0, 1)
