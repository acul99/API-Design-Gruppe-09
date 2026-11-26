import base64
import hashlib
import hmac
import json
import secrets
import threading
import uuid

import grpc
import charging_pb2 as pb
import charging_pb2_grpc as rpc
from common import call_dependency, now, require_text, trace


class ChargingSessionService(rpc.ChargingSessionServiceServicer):
    def __init__(self, point_channel, tariff_channel, dependency_timeout=0.5):
        self.points = rpc.ChargePointServiceStub(point_channel)
        self.tariffs = rpc.TariffServiceStub(tariff_channel)
        self.budget = dependency_timeout
        self.lock = threading.RLock()
        self.create_lock = threading.Lock()
        self.sessions = {}
        self.requests = {}
        self.secret = secrets.token_bytes(32)

    def _get(self, session_id, context):
        require_text(session_id, "session_id", context)
        with self.lock:
            session = self.sessions.get(session_id)
            if session is None:
                context.abort(grpc.StatusCode.NOT_FOUND, "Ladevorgang existiert nicht")
            return pb.ChargingSession.FromString(session.SerializeToString())

    def CreateChargingSession(self, request, context):
        metadata = trace(context, "CreateChargingSession")
        require_text(request.charge_point_id, "charge_point_id", context)
        try:
            if str(uuid.UUID(request.request_id)) != request.request_id:
                raise ValueError()
        except ValueError:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "request_id muss eine kanonische UUID sein")
        if request.customer_id:
            require_text(request.customer_id, "customer_id", context)
        # Simple prototype: serialize creates, but allow concurrent reads/streams.
        while not self.create_lock.acquire(timeout=0.02):
            if not context.is_active():
                context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "Warten auf Erstellung abgebrochen")
        try:
            fingerprint = (request.charge_point_id, request.customer_id)
            with self.lock:
                previous = self.requests.get(request.request_id)
                if previous and previous[0] != fingerprint:
                    context.abort(grpc.StatusCode.INVALID_ARGUMENT, "request_id mit anderen Daten wiederverwendet")
                session_id = previous[1] if previous else str(uuid.uuid4())
                if session_id in self.sessions:
                    return self._get(session_id, context)
                self.requests[request.request_id] = (fingerprint, session_id)
            # Quote first: a tariff timeout must not occupy a point.
            quote = call_dependency(self.tariffs.CalculateTariff,
                                    pb.CalculateTariffRequest(charge_point_id=request.charge_point_id),
                                    context, metadata, self.budget)
            call_dependency(self.points.ReserveChargePoint,
                            pb.ReserveChargePointRequest(charge_point_id=request.charge_point_id,
                                                         session_id=session_id),
                            context, metadata, self.budget)
            session = pb.ChargingSession(id=session_id, charge_point_id=request.charge_point_id,
                                         status=pb.SESSION_STATUS_CHARGING, tariff=quote,
                                         created_at=now(), customer_id=request.customer_id)
            # Commit even if the response has just timed out: replay returns this resource.
            with self.lock:
                self.sessions[session_id] = session
            return pb.ChargingSession.FromString(session.SerializeToString())
        finally:
            self.create_lock.release()

    def GetChargingSession(self, request, context):
        trace(context, "GetChargingSession")
        return self._get(request.session_id, context)

    def GetSessionTariff(self, request, context):
        trace(context, "GetSessionTariff")
        return self._get(request.session_id, context).tariff

    def _token(self, offset, end):
        payload = json.dumps([offset, end], separators=(",", ":")).encode()
        signature = hmac.digest(self.secret, payload, hashlib.sha256)
        return base64.urlsafe_b64encode(signature + payload).decode()

    def ListChargingSessions(self, request, context):
        trace(context, "ListChargingSessions")
        if not 0 <= request.page_size <= 100:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "page_size muss 0..100 sein")
        size = request.page_size or 10
        with self.lock:
            values = list(self.sessions.values())
            offset, end = 0, len(values)
            if request.page_token:
                try:
                    if len(request.page_token) > 512:
                        raise ValueError()
                    raw = base64.b64decode(request.page_token, altchars=b"-_", validate=True)
                    signature, payload = raw[:32], raw[32:]
                    if not hmac.compare_digest(signature, hmac.digest(self.secret, payload, hashlib.sha256)):
                        raise ValueError()
                    offset, end = json.loads(payload)
                    if not (type(offset) is int and type(end) is int and 0 <= offset <= end <= len(values)):
                        raise ValueError()
                except (ValueError, TypeError):
                    context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Ungueltiger oder veralteter page_token")
            stop = min(offset + size, end)
            return pb.ListChargingSessionsResponse(
                sessions=values[offset:stop], next_page_token=self._token(stop, end) if stop < end else "")
