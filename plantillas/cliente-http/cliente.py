"""Cliente HTTP reutilizable con reintentos y registro.

Las pruebas usan una sesión falsa: no hacen peticiones ni necesitan claves.
"""

from __future__ import annotations

import logging
import time
from typing import Any

import requests


class ClienteHTTP:
    """Pide JSON a una API y reintenta los fallos temporales del servidor o de la red."""

    def __init__(
        self,
        sesion: requests.Session | None = None,
        reintentos: int = 3,
        espera: float = 0.2,
        registro: logging.Logger | None = None,
    ) -> None:
        if reintentos < 1:
            raise ValueError("Hace falta al menos un intento")
        self.sesion = sesion or requests.Session()
        self.reintentos = reintentos
        self.espera = espera
        self.registro = registro or logging.getLogger("cliente-http")

    def obtener(self, url: str) -> Any:
        """Devuelve el JSON de `url`. Si falla en todos los intentos, lanza RuntimeError."""
        ultimo_error: Exception | None = None
        for intento in range(1, self.reintentos + 1):
            try:
                respuesta = self.sesion.get(url, timeout=10)
                if respuesta.status_code >= 500:
                    raise requests.HTTPError(
                        f"Error temporal {respuesta.status_code}", response=respuesta
                    )
                respuesta.raise_for_status()
                self.registro.info("Leído %s en el intento %d", url, intento)
                return respuesta.json()
            except (requests.RequestException, ValueError) as error:
                ultimo_error = error
                respuesta = getattr(error, "response", None)
                if respuesta is not None and 400 <= respuesta.status_code < 500:
                    raise RuntimeError(
                        f"No se ha podido leer {url}: el servidor respondió {respuesta.status_code}"
                    ) from error
                self.registro.warning(
                    "Falla %s en el intento %d de %d: %s",
                    url,
                    intento,
                    self.reintentos,
                    error,
                )
                if intento < self.reintentos:
                    time.sleep(self.espera * intento)
        raise RuntimeError(
            f"No se ha podido leer {url} tras {self.reintentos} intentos"
        ) from ultimo_error
