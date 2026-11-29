"""Reproducible live demo. Owns four processes on dynamically allocated ports."""
import json
from pathlib import Path
import time
import uuid

import grpc
import charging_pb2 as pb
import charging_pb2_grpc as rpc
from client import describe_error
from runtime import Cluster, ROOT, open_channel


def request(point="CP-001"):
    return pb.CreateChargingSessionRequest(charge_point_id=point, request_id=str(uuid.uuid4()),
                                           customer_id="kunde-09")


def reconnect_call(method, message, **kwargs):
    """Bounded retry while a previously stopped dependency reconnects.

    Used only with reads or idempotent Create + unchanged request_id.
    Domain errors and deadlines are never retried here.
    """
    end = time.monotonic() + 6
    while True:
        try:
            return method(message, **kwargs)
        except grpc.RpcError as error:
            if error.code() != grpc.StatusCode.UNAVAILABLE or time.monotonic() >= end:
                raise
            time.sleep(0.1)


def wait_for_unavailable(method, message, **kwargs):
    """Wait for TCP failure detection after killing a dependency process.

    An in-flight/reconnecting socket can first exhaust its deadline. Reuse the
    same idempotency key; measure the stable transport-failure state afterwards.
    """
    end = time.monotonic() + 6
    while True:
        try:
            method(message, **kwargs)
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.UNAVAILABLE:
                return
            if error.code() != grpc.StatusCode.DEADLINE_EXCEEDED or time.monotonic() >= end:
                raise
        else:
            raise AssertionError("Ausgeschalteter Dienst antwortet unerwartet erfolgreich")
        time.sleep(0.1)


def main():
    results = []
    output = ROOT / "output" / "demo"
    output.mkdir(parents=True, exist_ok=True)
    with Cluster(dynamic_ports=True, log_dir=output) as cluster:
        with (open_channel(cluster.target("session")) as session_channel,
              open_channel(cluster.target("point")) as point_channel,
              open_channel(cluster.target("tariff")) as tariff_channel,
              open_channel(cluster.target("metering")) as metering_channel):
            sessions = rpc.ChargingSessionServiceStub(session_channel)
            points = rpc.ChargePointServiceStub(point_channel)
            tariffs = rpc.TariffServiceStub(tariff_channel)
            metering = rpc.MeteringServiceStub(metering_channel)
            options = {"timeout": 4, "metadata": (("x-correlation-id", "gruppe09-demo"),)}

            def expect(label, code, method, message):
                try:
                    method(message, **options)
                except grpc.RpcError as error:
                    if error.code() != code:
                        raise AssertionError(f"{label}: {error.code().name} statt {code.name}") from error
                    print(f"[OK] {label}: {describe_error(error)}", flush=True)
                    results.append({"scenario": label, "status": error.code().name,
                                    "details": error.details()})
                else:
                    raise AssertionError(f"{label}: erwarteter Fehler fehlt")

            original = request()
            session = sessions.CreateChargingSession(original, **options)
            replay = sessions.CreateChargingSession(original, **options)
            assert session == replay
            print("Normalbetrieb: Create ChargingSession, Replay und Streaming")
            print(f"[OK] Create + Replay: {session.id}; Tarif {session.tariff.price_micros_per_kwh} micro-EUR/kWh")
            print("[OK] Messwerte via Server-Streaming:")
            # Bei 11 kW entstehen etwa 3 Wh pro Sekunde. Mit 100 ms Abstand
            # wuerden die ersten drei Werte auf jeweils 0 ganze Wh abgerundet.
            values = list(metering.WatchMeterValues(pb.WatchMeterValuesRequest(
                session_id=session.id, max_values=3, interval_ms=1000), **options))
            assert len(values) == 3
            for value in values:
                print(f"  #{value.sequence}: {value.energy_wh} Wh, {value.power_w} W")

            def next_scenario(label, *, trigger, origin, code, reaction, impact, recovery):
                print(f"\n--- Fehlerszenario: {label} ---", flush=True)
                print(f"  Ausloeser: {trigger}", flush=True)
                print(f"  Fehlerquelle: {origin}", flush=True)
                print(f"  Erwarteter Status: Ursprung {code} -> Consumer {code}", flush=True)
                print(f"  Consumer: RpcError abfangen; {reaction}", flush=True)
                print(f"  Auswirkungen: {impact}", flush=True)
                print(f"  Weiterbetrieb: {recovery}", flush=True)
                input("Zum Starten Enter druecken ... ")

            next_scenario("Unbekannter Ladevorgang",
                          trigger="GetChargingSession mit session_id=unbekannt.",
                          origin="Session-Service findet die Session nicht.", code="NOT_FOUND",
                          reaction="Session-ID pruefen, kein unveraenderter Retry.",
                          impact="Keine Folgeaufrufe und keine Zustandsaenderung.",
                          recovery="Bekannte Sessions bleiben abrufbar; Abschlusspruefung folgt.")
            expect("Unbekannter Ladevorgang", grpc.StatusCode.NOT_FOUND,
                   sessions.GetChargingSession, pb.GetChargingSessionRequest(session_id="unbekannt"))
            next_scenario("Unbekannte Ladesaeule",
                          trigger="CreateChargingSession fuer CP-999.",
                          origin="Point-Service findet die Saeule beim Reservieren nicht.", code="NOT_FOUND",
                          reaction="Saeulen-ID korrigieren; fuer andere Eingaben neue request_id verwenden.",
                          impact="Tarifangebot berechnet, keine Belegung und keine neue Session.",
                          recovery="Create an vorhandenen freien Saeulen bleibt moeglich.")
            expect("Unbekannte Ladesaeule", grpc.StatusCode.NOT_FOUND,
                   sessions.CreateChargingSession, request("CP-999"))
            next_scenario("Ungueltige Eingabe",
                          trigger="CreateChargingSession mit leerer charge_point_id.",
                          origin="Eingangsvalidierung im Session-Service.", code="INVALID_ARGUMENT",
                          reaction="Eingabe korrigieren, kein unveraenderter Retry.",
                          impact="Tariff und Point werden nicht aufgerufen; kein Zustand geaendert.",
                          recovery="Gueltige Anfragen koennen sofort weiterverarbeitet werden.")
            expect("Ungueltige Eingabe", grpc.StatusCode.INVALID_ARGUMENT,
                   sessions.CreateChargingSession, request(""))
            next_scenario("Bereits belegte Ladesaeule",
                          trigger="Neuer Create fuer die bereits belegte CP-001 mit neuer request_id.",
                          origin="Point-Service erkennt OCCUPIED fuer eine andere Session.",
                          code="FAILED_PRECONDITION", reaction="Andere freie Saeule waehlen.",
                          impact="Tarifangebot verworfen; bestehende Session und Belegung bleiben erhalten.",
                          recovery="Andere freie Saeulen funktionieren; urspruenglicher Create bleibt wiederholbar.")
            expect("Bereits belegte Ladesaeule", grpc.StatusCode.FAILED_PRECONDITION,
                   sessions.CreateChargingSession, request("CP-001"))
            next_scenario("Gesperrte Ladesaeule",
                          trigger="CreateChargingSession fuer die gesperrte CP-006.",
                          origin="Point-Service erkennt BLOCKED.", code="FAILED_PRECONDITION",
                          reaction="Andere freie Saeule waehlen, keine blinden Retries.",
                          impact="Tarifangebot verworfen; Sperre bleibt erhalten, keine neue Session.",
                          recovery="Verfuegbare Saeulen koennen weiterhin belegt werden.")
            expect("Gesperrte Ladesaeule", grpc.StatusCode.FAILED_PRECONDITION,
                   sessions.CreateChargingSession, request("CP-006"))

            next_scenario("ChargePointService beendet",
                          trigger="Point-Prozess beenden, danach Create fuer CP-002.",
                          origin="gRPC-Client im Session-Service; bis zur Ausfallerkennung ist auch ein Timeout moeglich.",
                          code="UNAVAILABLE", reaction="Nach Neustart mit derselben request_id wiederholen.",
                          impact="Tarif berechnet, keine neue Session; Point-Neustart verliert Belegungen.",
                          recovery="Demo stellt CP-001-Belegung wieder her; danach gelingt Create fuer CP-002.")
            cluster.stop("point")
            retry_request = request("CP-002")
            wait_for_unavailable(sessions.CreateChargingSession, retry_request, **options)
            expect("ChargePointService beendet", grpc.StatusCode.UNAVAILABLE,
                   sessions.CreateChargingSession, retry_request)
            cluster.start("point")
            # Restart loses point memory: reserve the existing session again explicitly.
            reconnect_call(points.ReserveChargePoint, pb.ReserveChargePointRequest(
                charge_point_id="CP-001", session_id=session.id), **options)
            recovered = reconnect_call(sessions.CreateChargingSession, retry_request, **options)
            print(f"[OK] Nach Neustart: Create {recovered.id}; Replay mit derselben request_id")

            next_scenario("Tarif 2s bei internem Budget 0.5s",
                          trigger="Tariff um 2 s verzoegern; internes RPC-Budget 0,5 s, Consumer-Budget 4 s.",
                          origin="Deadline des ausgehenden Tarif-RPC im Session-Service.",
                          code="DEADLINE_EXCEEDED", reaction="Nach Reparatur dieselbe request_id wiederholen.",
                          impact="Tarifarbeit wird abgebrochen; keine Reservierung, CP-003 bleibt frei.",
                          recovery="Demo prueft CP-003 und erstellt nach Tarif-Neustart die Session.")
            cluster.stop("tariff")
            cluster.start("tariff", delay_seconds=2)
            slow_request = request("CP-003")
            # Allow only transient reconnection errors to retry; the deadline must escape.
            expect("Tarif 2s bei internem Budget 0.5s", grpc.StatusCode.DEADLINE_EXCEEDED,
                   lambda message, **opts: reconnect_call(sessions.CreateChargingSession, message, **opts),
                   slow_request)
            point = points.GetChargePoint(pb.GetChargePointRequest(charge_point_id="CP-003"), **options)
            assert point.availability == pb.AVAILABILITY_AVAILABLE
            print("[OK] Nach Deadline: CP-003 weiterhin verfuegbar")
            cluster.stop("tariff")
            cluster.start("tariff")
            after_timeout = reconnect_call(sessions.CreateChargingSession, slow_request, **options)
            print(f"[OK] Nach Tarif-Reparatur: {after_timeout.id}")

            tariffs.SetTariff(pb.SetTariffRequest(price_micros_per_kwh=550000), **options)
            new_session = sessions.CreateChargingSession(request("CP-004"), **options)
            old_tariff = sessions.GetSessionTariff(pb.GetSessionTariffRequest(session_id=session.id), **options)
            assert old_tariff.price_micros_per_kwh == 420000
            assert new_session.tariff.price_micros_per_kwh == 550000
            print("[OK] Tarifwechsel: alte Sitzung 0.42, neue Sitzung 0.55 EUR/kWh")
            page = sessions.ListChargingSessions(pb.ListChargingSessionsRequest(page_size=2), **options)
            next_page = sessions.ListChargingSessions(pb.ListChargingSessionsRequest(
                page_size=2, page_token=page.next_page_token), **options)
            assert len(page.sessions) == 2 and len(next_page.sessions) == 2 and not next_page.next_page_token
            print("[OK] Pagination: zwei Seiten mit je zwei Ladevorgaengen")
            # A subsequent normal RPC demonstrates that earlier domain failures are isolated.
            assert sessions.GetChargingSession(pb.GetChargingSessionRequest(session_id=session.id), **options).id == session.id
            report = {"success": True, "failure_scenarios": results,
                      "checks": ["create/replay", "streaming", "recovery", "tariff snapshot", "pagination"],
                      "correlation_id": "gruppe09-demo"}
            (output / "ergebnisse.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Demo erfolgreich. Ergebnis: {output / 'ergebnisse.json'}", flush=True)


if __name__ == "__main__":
    main()
