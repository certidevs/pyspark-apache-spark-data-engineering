from pyspark.sql import Row
from pyspark.sql.streaming import StatefulProcessor
from pyspark.sql.types import LongType, StructField, StructType

PLAZO_MS = 60 * 60 * 1000
ESTADO = StructType([StructField("ms", LongType(), True)])


class AvisoSinPago(StatefulProcessor):
    def init(self, handle):
        self.handle = handle
        self.pedido = handle.getValueState("pedido", ESTADO)
        self.pago = handle.getValueState("pago", ESTADO)

    def handleInputRows(self, key, rows, timerValues):
        for fila in rows:
            if fila.tipo == "pedido":
                self.llega_pedido(fila.ms)
            else:
                self.llega_pago(fila.ms)
        return iter([])

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        expira = expiredTimerInfo.getExpiryTimeInMs()
        if self.pedido.exists() and expira == self.pedido.get()[0] + PLAZO_MS:
            pedido = self.pedido.get()[0]
            self.pedido.clear()
            yield Row(pedido_id=key[0], pedido_ms=pedido)
        if self.pago.exists() and expira == self.pago.get()[0]:
            self.pago.clear()

    def close(self):
        pass

    def llega_pedido(self, ms):
        if self.pedido.exists():
            return
        self.pedido.update((ms,))
        if self.pago.exists():
            pago = self.pago.get()[0]
            self.pago.clear()
            self.handle.deleteTimer(pago)
            if ms <= pago <= ms + PLAZO_MS:
                self.pedido.clear()
                return
        self.handle.registerTimer(ms + PLAZO_MS)

    def llega_pago(self, ms):
        if self.pedido.exists():
            pedido = self.pedido.get()[0]
            if pedido <= ms <= pedido + PLAZO_MS:
                self.pedido.clear()
                self.handle.deleteTimer(pedido + PLAZO_MS)
        else:
            self.pago.update((ms,))
            self.handle.registerTimer(ms)
