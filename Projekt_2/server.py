"""One independently startable process per service, following chapter 5."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import logging
import math
import signal

import grpc
import charging_pb2_grpc as rpc
from charge_point import ChargePointService
from metering import MeteringService
from session import ChargingSessionService
from tariff import TariffService

PORTS = {"session": 50051, "point": 50052, "tariff": 50053, "metering": 50054}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", choices=PORTS)
    parser.add_argument("--port", type=int)
    parser.add_argument("--point-target", default="127.0.0.1:50052")
    parser.add_argument("--tariff-target", default="127.0.0.1:50053")
    parser.add_argument("--session-target", default="127.0.0.1:50051")
    parser.add_argument("--dependency-timeout", type=float, default=0.5)
    parser.add_argument("--delay-seconds", type=float, default=0, help="Tariff fault injection")
    args = parser.parse_args()
    if not math.isfinite(args.dependency_timeout) or args.dependency_timeout <= 0:
        parser.error("dependency-timeout muss endlich und > 0 sein")
    if not math.isfinite(args.delay_seconds) or args.delay_seconds < 0:
        parser.error("delay-seconds muss endlich und >= 0 sein")
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{args.service}] %(message)s")
    channels = []

    def channel(target):
        value = grpc.insecure_channel(target, options=[
            ("grpc.initial_reconnect_backoff_ms", 100),
            ("grpc.min_reconnect_backoff_ms", 100),
            ("grpc.max_reconnect_backoff_ms", 500),
        ])
        channels.append(value)
        return value

    server = grpc.server(ThreadPoolExecutor(max_workers=16), maximum_concurrent_rpcs=64)
    if args.service == "point":
        rpc.add_ChargePointServiceServicer_to_server(ChargePointService(), server)
    elif args.service == "tariff":
        rpc.add_TariffServiceServicer_to_server(TariffService(args.delay_seconds), server)
    elif args.service == "session":
        rpc.add_ChargingSessionServiceServicer_to_server(
            ChargingSessionService(channel(args.point_target), channel(args.tariff_target),
                                   args.dependency_timeout), server)
    else:
        rpc.add_MeteringServiceServicer_to_server(
            MeteringService(channel(args.session_target), args.dependency_timeout), server)
    port = args.port if args.port is not None else PORTS[args.service]
    try:
        if not server.add_insecure_port(f"127.0.0.1:{port}"):
            raise RuntimeError(f"Port {port} konnte nicht gebunden werden")
        server.start()
        def stop(*_):
            server.stop(1)
        signal.signal(signal.SIGTERM, stop)
        logging.info("bereit auf 127.0.0.1:%s", port)
        server.wait_for_termination()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop(1).wait(2)
        for value in channels:
            value.close()


if __name__ == "__main__":
    main()
