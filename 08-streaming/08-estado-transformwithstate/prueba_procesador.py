from pyspark.sql import Row
from pyspark.sql.streaming import TwsTester

from procesador import PLAZO_MS, AvisoSinPago

HORA = 60 * 60 * 1000
INICIO = 1_000_000_000_000


def nuevo():
    return TwsTester(
        AvisoSinPago(), timeMode="EventTime", eventTimeExtractor=lambda fila: fila.ms
    )


def pedido(ms):
    return Row(tipo="pedido", ms=ms)


def pago(ms):
    return Row(tipo="pago", ms=ms)


def comprueba(nombre, obtenido, esperado):
    assert obtenido == esperado, f"{nombre}: obtenido {obtenido!r}; esperado {esperado!r}"
    print("OK   ", nombre, obtenido)


prueba = nuevo()
prueba.test("p1", [pedido(INICIO)])
comprueba(
    "sin pago, antes del plazo:", prueba.setWatermark(INICIO + HORA - 60000), []
)
comprueba(
    "sin pago, al vencer:",
    prueba.setWatermark(INICIO + PLAZO_MS),
    [Row(pedido_id="p1", pedido_ms=INICIO)],
)

prueba = nuevo()
prueba.test("p2", [pedido(INICIO)])
prueba.test("p2", [pago(INICIO + 20 * 60 * 1000)])
comprueba("pagado a los 20 minutos:", prueba.setWatermark(INICIO + 2 * HORA), [])
comprueba("estado borrado tras el pago:", prueba.peekValueState("pedido", "p2"), None)

prueba = nuevo()
prueba.test("p3", [pago(INICIO + 10 * 60 * 1000)])
prueba.test("p3", [pedido(INICIO)])
comprueba(
    "pago que llega antes que el pedido:", prueba.setWatermark(INICIO + 2 * HORA), []
)

prueba = nuevo()
prueba.test("p4", [pedido(INICIO)])
prueba.test("p4", [pago(INICIO + 95 * 60 * 1000)])
comprueba(
    "pago a los 95 minutos, fuera de plazo:",
    prueba.setWatermark(INICIO + PLAZO_MS),
    [Row(pedido_id="p4", pedido_ms=INICIO)],
)
