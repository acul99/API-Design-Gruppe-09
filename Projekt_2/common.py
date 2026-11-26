"""Shared transport concerns; domain data stays in protobuf messages."""
import logging
import re
import threading
import uuid

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

LOG = logging.getLogger("charging")


def now():
    value = Timestamp()
    value.GetCurrentTime()
    return value


def require_text(value, field, context):
    if not value or value != value.strip() or len(value) > 128:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                      f"{field}: 1..128 Zeichen, keine Rand-Leerzeichen erforderlich")


def trace(context, operation):
    value = dict(context.invocation_metadata()).get("x-correlation-id", str(uuid.uuid4()))
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", value):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Ungueltige x-correlation-id")
    LOG.info("correlation=%s rpc=%s", value, operation)
    context.set_trailing_metadata((("x-correlation-id", value),))
    return (("x-correlation-id", value),)


def call_dependency(method, request, context, metadata, budget):
    """Python needs explicit propagation of the caller's remaining time budget."""
    remaining = context.time_remaining()
    timeout = min(budget, remaining) if remaining is not None else budget
    if timeout <= 0 or not context.is_active():
        context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "Aufrufbudget aufgebraucht")
    try:
        return method(request, timeout=timeout, metadata=metadata)
    except grpc.RpcError as error:
        LOG.warning("dependency status=%s detail=%s", error.code().name, error.details())
        # Preserve useful domain/transport semantics at the intermediary.
        allowed = {grpc.StatusCode.NOT_FOUND, grpc.StatusCode.INVALID_ARGUMENT,
                   grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.UNAVAILABLE,
                   grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.CANCELLED}
        code = error.code() if error.code() in allowed else grpc.StatusCode.INTERNAL
        context.abort(code, f"Abhaengiger Dienst: {error.details()}")


def cancellable_delay(context, seconds):
    done = threading.Event()
    if not context.add_callback(done.set):
        return False
    return not done.wait(seconds) and context.is_active()
