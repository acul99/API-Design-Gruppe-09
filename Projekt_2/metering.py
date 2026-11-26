import time
import threading

import grpc
import charging_pb2 as pb
import charging_pb2_grpc as rpc
from common import call_dependency, now, trace


class MeteringService(rpc.MeteringServiceServicer):
    def __init__(self, session_channel, dependency_timeout=0.5):
        self.sessions = rpc.ChargingSessionServiceStub(session_channel)
        self.budget = dependency_timeout

    def WatchMeterValues(self, request, context):
        metadata = trace(context, "WatchMeterValues")
        interval = request.interval_ms or 500
        if not 100 <= interval <= 5000 or request.max_values > 10000:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "interval_ms: 100..5000; max_values: 0..10000")
        session = call_dependency(self.sessions.GetChargingSession,
                                  pb.GetChargingSessionRequest(session_id=request.session_id),
                                  context, metadata, self.budget)
        cancelled = threading.Event()
        if not context.add_callback(cancelled.set):
            return
        sequence = 0
        while context.is_active():
            sequence += 1
            # Simulated sensor: cumulative energy since creation, fixed 11 kW.
            # Use UTC seconds/nanos directly to avoid local timezone effects.
            elapsed = max(0, time.time() - session.created_at.seconds - session.created_at.nanos / 1e9)
            yield pb.MeterValue(session_id=session.id, measured_at=now(),
                                energy_wh=int(11000 * elapsed / 3600), power_w=11000,
                                temperature_millicelsius=32000 + sequence % 10 * 100,
                                sequence=sequence)
            if request.max_values and sequence >= request.max_values:
                return
            if cancelled.wait(interval / 1000):
                return
