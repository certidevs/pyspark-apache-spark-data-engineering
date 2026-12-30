"""Pruebas del cliente HTTP sin llamadas a una API real."""

import logging

import pytest
import requests

from cliente import ClienteHTTP


class RespuestaFalsa:
    def __init__(self, estado: int, datos=None) -> None:
        self.status_code = estado
        self.datos = datos if datos is not None else {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"Estado {self.status_code}", response=self)

    def json(self):
        return self.datos


class SesionFalsa:
    def __init__(self, respuestas: list[RespuestaFalsa]) -> None:
        self.respuestas = list(respuestas)
        self.llamadas = []

    def get(self, url: str, timeout: int):
        self.llamadas.append((url, timeout))
        return self.respuestas.pop(0)


def test_reintenta_y_devuelve_el_json(caplog) -> None:
    sesion = SesionFalsa(
        [RespuestaFalsa(503), RespuestaFalsa(503), RespuestaFalsa(200, {"ok": True})]
    )
    cliente = ClienteHTTP(sesion=sesion, reintentos=3, espera=0)
    with caplog.at_level(logging.INFO, logger="cliente-http"):
        resultado = cliente.obtener("https://example.invalid/datos")
    assert resultado == {"ok": True}
    assert len(sesion.llamadas) == 3
    assert "intento 3" in caplog.text


def test_agota_los_reintentos() -> None:
    sesion = SesionFalsa([RespuestaFalsa(503), RespuestaFalsa(503)])
    cliente = ClienteHTTP(sesion=sesion, reintentos=2, espera=0)
    with pytest.raises(RuntimeError, match="tras 2 intentos"):
        cliente.obtener("https://example.invalid/datos")
    assert len(sesion.llamadas) == 2


def test_no_reintenta_un_error_de_cliente() -> None:
    sesion = SesionFalsa([RespuestaFalsa(404)])
    cliente = ClienteHTTP(sesion=sesion, reintentos=3, espera=0)
    with pytest.raises(RuntimeError, match="respondió 404"):
        cliente.obtener("https://example.invalid/datos")
    assert len(sesion.llamadas) == 1
