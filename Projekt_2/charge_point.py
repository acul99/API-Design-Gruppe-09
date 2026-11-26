import threading

import grpc
import charging_pb2 as pb
import charging_pb2_grpc as rpc
from common import require_text, trace


class ChargePointService(rpc.ChargePointServiceServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.points = {
            f"CP-{i:03d}": pb.ChargePoint(
                id=f"CP-{i:03d}", max_power_w=11000,
                availability=pb.AVAILABILITY_AVAILABLE if i < 6 else pb.AVAILABILITY_BLOCKED)
            for i in range(1, 7)
        }

    def _get(self, point_id, context):
        require_text(point_id, "charge_point_id", context)
        point = self.points.get(point_id)
        if point is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "Ladesaeule existiert nicht")
        return point

    def GetChargePoint(self, request, context):
        trace(context, "GetChargePoint")
        with self.lock:
            return pb.ChargePoint.FromString(self._get(request.charge_point_id, context).SerializeToString())

    def ReserveChargePoint(self, request, context):
        trace(context, "ReserveChargePoint")
        require_text(request.session_id, "session_id", context)
        with self.lock:
            point = self._get(request.charge_point_id, context)
            if point.availability == pb.AVAILABILITY_OCCUPIED and point.session_id == request.session_id:
                return pb.ChargePoint.FromString(point.SerializeToString())
            if point.availability != pb.AVAILABILITY_AVAILABLE:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "Ladesaeule belegt oder gesperrt")
            if not context.is_active():
                context.abort(grpc.StatusCode.CANCELLED, "Reservierung abgebrochen")
            point.availability = pb.AVAILABILITY_OCCUPIED
            point.session_id = request.session_id
            return pb.ChargePoint.FromString(point.SerializeToString())
