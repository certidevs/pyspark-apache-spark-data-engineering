import sys

from confluent_kafka import Producer

productor = Producer(
    {
        "bootstrap.servers": "127.0.0.1:9092",
        "broker.address.family": "v4",
    }
)
confirmados = []
errores = []


def al_entregar(error, mensaje):
    if error is not None:
        errores.append(str(error))
    else:
        confirmados.append(mensaje)


for ruta in sys.argv[1:]:
    with open(ruta, encoding="utf-8") as fichero:
        for linea in fichero.read().splitlines():
            productor.produce(
                "pedidos", value=linea.encode("utf-8"), on_delivery=al_entregar
            )
pendientes = productor.flush()
if pendientes:
    raise RuntimeError(f"Quedan {pendientes} mensajes sin entregar")
if errores:
    raise RuntimeError("Falló la entrega de mensajes: " + "; ".join(errores))
print("Mensajes confirmados:", len(confirmados))
