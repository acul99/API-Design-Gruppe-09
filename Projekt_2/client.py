"""Command-line consumer with explicit deadlines, metadata and RpcError handling."""
import argparse
from decimal import Decimal
import math
import sys
import uuid

import grpc
from google.protobuf.json_format import MessageToJson
import charging_pb2 as pb
import charging_pb2_grpc as rpc


def describe_error(error):
    reactions = {
        grpc.StatusCode.NOT_FOUND: "ID pruefen; Ressource wurde nicht gefunden.",
        grpc.StatusCode.INVALID_ARGUMENT: "Eingaben korrigieren.",
        grpc.StatusCode.FAILED_PRECONDITION: "Andere verfuegbare Ladesaeule waehlen.",
        grpc.StatusCode.UNAVAILABLE: "Dienst starten; Create nur mit derselben request_id wiederholen.",
        grpc.StatusCode.DEADLINE_EXCEEDED: "Zeitbudget pruefen; Create mit derselben request_id wiederholen.",
    }
    return f"{error.code().name}: {error.details()} | {reactions.get(error.code(), 'Aufruf abbrechen und Ursache pruefen.')}"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=5)
    parser.add_argument("--correlation-id", default=str(uuid.uuid4()))
    parser.add_argument("--session-target", default="127.0.0.1:50051")
    parser.add_argument("--point-target", default="127.0.0.1:50052")
    parser.add_argument("--tariff-target", default="127.0.0.1:50053")
    parser.add_argument("--metering-target", default="127.0.0.1:50054")
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("charge_point_id")
    create.add_argument("--customer-id", default="")
    create.add_argument("--request-id", default=str(uuid.uuid4()))
    for name in ("get", "tariff", "point", "watch"):
        command = commands.add_parser(name)
        command.add_argument("id")
        if name == "watch":
            command.add_argument("--count", type=int, default=5)
            command.add_argument("--interval-ms", type=int, default=500)
    listing = commands.add_parser("list")
    listing.add_argument("--page-size", type=int, default=10)
    listing.add_argument("--page-token", default="")
    price = commands.add_parser("set-price")
    price.add_argument("micros_per_kwh", type=int)
    args = parser.parse_args(argv)
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("timeout muss endlich und > 0 sein")
    if args.command == "watch" and (not 0 <= args.count <= 10000 or not 100 <= args.interval_ms <= 5000):
        parser.error("watch: count muss 0..10000 und interval-ms 100..5000 sein")
    target = (args.point_target if args.command == "point" else
              args.tariff_target if args.command == "set-price" else
              args.metering_target if args.command == "watch" else args.session_target)
    metadata = (("x-correlation-id", args.correlation_id),)
    if args.command == "create":
        print(f"request_id={args.request_id} (fuer Wiederholung aufbewahren)", flush=True)
    try:
        with grpc.insecure_channel(target) as channel:
            sessions = rpc.ChargingSessionServiceStub(channel)
            operations = {
                "create": (sessions.CreateChargingSession, lambda: pb.CreateChargingSessionRequest(
                    charge_point_id=args.charge_point_id, request_id=args.request_id, customer_id=args.customer_id)),
                "get": (sessions.GetChargingSession, lambda: pb.GetChargingSessionRequest(session_id=args.id)),
                "tariff": (sessions.GetSessionTariff, lambda: pb.GetSessionTariffRequest(session_id=args.id)),
                "list": (sessions.ListChargingSessions, lambda: pb.ListChargingSessionsRequest(
                    page_size=args.page_size, page_token=args.page_token)),
                "point": (rpc.ChargePointServiceStub(channel).GetChargePoint,
                          lambda: pb.GetChargePointRequest(charge_point_id=args.id)),
                "set-price": (rpc.TariffServiceStub(channel).SetTariff,
                              lambda: pb.SetTariffRequest(price_micros_per_kwh=args.micros_per_kwh)),
                "watch": (rpc.MeteringServiceStub(channel).WatchMeterValues,
                          lambda: pb.WatchMeterValuesRequest(session_id=args.id, max_values=args.count,
                                                            interval_ms=args.interval_ms)),
            }
            method, build = operations[args.command]
            result = method(build(), timeout=args.timeout, metadata=metadata)
            if args.command == "watch":
                try:
                    for reading in result:
                        print(MessageToJson(reading, preserving_proto_field_name=True))
                finally:
                    result.cancel()
            else:
                print(MessageToJson(result, preserving_proto_field_name=True))
                if args.command in ("tariff", "set-price"):
                    print(f"Preis: {Decimal(result.price_micros_per_kwh) / 1000000:.6f} EUR/kWh")
        return 0
    except grpc.RpcError as error:
        print(describe_error(error), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Aufruf vom Consumer abgebrochen.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
