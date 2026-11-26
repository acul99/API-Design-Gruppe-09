import threading
import uuid

import grpc
import charging_pb2 as pb
import charging_pb2_grpc as rpc
from common import cancellable_delay, now, require_text, trace


class TariffService(rpc.TariffServiceServicer):
    def __init__(self, delay_seconds=0):
        self.delay_seconds = delay_seconds
        self.price = 420000
        self.lock = threading.Lock()

    def _quote(self):
        return pb.Tariff(id=str(uuid.uuid4()), price_micros_per_kwh=self.price,
                         currency="EUR", calculated_at=now())

    def CalculateTariff(self, request, context):
        trace(context, "CalculateTariff")
        require_text(request.charge_point_id, "charge_point_id", context)
        if self.delay_seconds and not cancellable_delay(context, self.delay_seconds):
            context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "Tarifberechnung abgebrochen")
        with self.lock:
            return self._quote()

    def SetTariff(self, request, context):
        trace(context, "SetTariff")
        if not 1 <= request.price_micros_per_kwh <= 10000000:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Preis muss > 0 und <= 10 EUR/kWh sein")
        with self.lock:
            self.price = request.price_micros_per_kwh
            return self._quote()
