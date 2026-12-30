import json
from pathlib import Path

pedido = {
    "evento_id": "ped-55926",
    "pedido_id": 55926,
    "cliente_id": 301,
    "fecha": "2025-12-02T10:15:00+01:00",
    "canal": "Web",
    "total": "64.90",
}
pago = {
    "pago_id": "pag-55926",
    "pedido_id": 55926,
    "fecha": "2025-12-02T10:20:00+01:00",
    "importe": "64.90",
    "metodo": "Tarjeta",
}
Path("datos/flujo/pedidos/pedidos-10.jsonl").write_text(
    json.dumps(pedido) + "\n", encoding="utf-8"
)
Path("datos/flujo/pagos/pagos-09.jsonl").write_text(
    json.dumps(pago) + "\n", encoding="utf-8"
)
print("Pedido y pago del martes escritos")
