# Architektur und API-Entscheidungen

## 1. Servicegrenzen und Ablauf

Der ChargingSessionService besitzt die Ladevorgänge und koordiniert deren Erstellung. Der ChargePointService besitzt exklusiv Verfügbarkeit und Belegung der Ladepunkte. Nur er darf eine freie Säule atomar belegen. Der TariffService besitzt die Preisregeln und erzeugt unveränderliche Preisangebote. Der MeteringService stellt einen sitzungsbezogenen Strom simulierter Messwerte bereit. So bleiben Preisänderungen, Gerätezustand und Ladevorgänge fachlich getrennt.

Die vier Provider laufen in vier unabhängigen Prozessen. Der CLI-Consumer nutzt generierte Stubs. Auch die interne Kommunikation läuft über echte gRPC-Channels; kein Dienst greift auf die Python-Datenstrukturen eines anderen Dienstes zu.

Beim Create durchläuft der Aufruf folgende Schritte:

1. Consumer sendet charge_point_id, request_id und optional customer_id an den Session-Provider.
2. Session validiert die Daten und prüft die Request-ID. Ein bereits abgeschlossener Aufruf liefert unverändert dieselbe Ressource.
3. Session ruft Tariff.CalculateTariff auf und erhält ein Preisangebot.
4. Session ruft Point.ReserveChargePoint mit einer vom Session-Provider vergebenen UUID auf.
5. Point belegt die Säule atomar und gibt ihren Zustand zurück.
6. Session speichert die Ressource mit Preisangebot und liefert sie an den Consumer.

Der Session-Service ist somit Provider und Consumer. Erst Tarif, dann Belegung: Eine verspätete Tarifantwort verursacht keine Belegung. Der Tarif wird als Snapshot zugeordnet. SetTariff verändert den Preis zukünftiger Sitzungen; bereits akzeptierte Angebote bleiben erhalten. GetSessionTariff liefert diesen zugeordneten Tarif und kontaktiert dazu keinen anderen Dienst.

Für WatchMeterValues ruft Metering zunächst Session.GetChargingSession auf. Bei unbekannter ID entsteht NOT_FOUND. Danach sendet Metering bis zum angeforderten Limit, bis zum Ablauf der Stream-Deadline oder bis zur Cancellation neue Messwerte. Es ist eine Simulation mit 11 kW, kumulierter Energie in Wh und Temperaturwerten um 32 Grad Celsius. Ein erneuter Stream beginnt mit Sequenz 1, berechnet die Energie aber weiter ab Erstellungszeitpunkt. Die Sequenz gilt je Stream, nicht als globale Ereignis-ID.

Alternative: Ein Monolith wäre einfacher und würde keine Teilausfälle zwischen Diensten erzeugen. Die Aufteilung macht dagegen Verantwortlichkeiten und die in der Aufgabe verlangte Doppelrolle sichtbar. Eine gemeinsame Datenbank aller vier Dienste würde die Grenzen unterlaufen.

## 2. Vertragsgestaltung

Package charging.api.v1 schafft einen klaren Namensraum und erlaubt später eine getrennte Hauptversion. RPC-Namen benennen fachliche Operationen in UpperCamelCase. Felder verwenden lower_snake_case. Jeder RPC besitzt einen eigenen Request-Typ. Unary-Antworten liefern direkt die betreffende Ressource; bei Listen ist ein eigener Response-Typ wegen sessions und next_page_token erforderlich. Auf zusätzliche leere Response-Hüllen wurde im überschaubaren Prototyp verzichtet.

IDs sind Strings: Session- und Tarif-IDs vergibt der jeweilige Provider als UUID. Die Ladepunkte besitzen vorgegebene fachliche IDs CP-001 bis CP-006. Die vom Consumer erzeugte request_id ist ausschließlich ein Idempotenzschlüssel und ersetzt keine Ressourcen-ID. customer_id ist ein fachlicher Verweis und deshalb Teil der Message. Es werden keine personenbezogenen Kundendaten gespeichert.

SessionStatus und Availability besitzen jeweils einen UNSPECIFIED-Wert mit Nummer 0. Der Server erzeugt explizit CHARGING, AVAILABLE, OCCUPIED oder BLOCKED. Consumer können somit ungesetzte Werte erkennen und sollten unbekannte Enum-Werte bei künftigen Erweiterungen behandeln. Im Prototyp existiert ein aktiver Sitzungsstatus; Anlegen startet die simulierte Ladung. Beenden, Abrechnen und Freigeben sind nicht implementiert.

Preise verwenden int64 in Mikro-EUR pro kWh, zum Beispiel 420000 für 0,42 EUR/kWh. Damit werden Tarifpreise exakt repräsentiert. Gleitkommarundung wird nicht in Geldwerten gespeichert. currency ist explizit EUR. Energie wird als int64 in Wh, Leistung als int32 in W und Temperatur als int32 in Milligrad Celsius übertragen. Timestamps verwenden google.protobuf.Timestamp mit UTC-Sekunden und Nanosekunden. Positive Preisgrenzen und Stringregeln prüft der Provider zusätzlich zum Protobuf-Typ.

Feldnummern 1-7 halten den Vertrag kompakt. Bestehende Nummern werden bei Evolution nicht geändert. Kommentare im Vertrag beschreiben Einheiten, Defaults und die Reserve-/Belegungssemantik. max_values=0 bedeutet unbegrenztes Streaming, interval_ms=0 den Standard von 500 ms. Sonst sind Intervalle 100-5000 ms und höchstens 10000 Messwerte zulässig.

## 3. Pagination und Parallelität

page_size=0 liefert bis zu 10 Elemente, explizit sind 1-100 möglich. Ein leerer page_token startet eine Liste. next_page_token ist leer, wenn keine weitere Seite existiert. Der Consumer behandelt Tokens als opak.

Der Token kodiert Offset und obere Grenze des beim ersten Aufruf bestehenden Bestands und trägt eine HMAC-Signatur mit einem pro Prozess erzeugten Geheimnis. Dadurch erzeugen manipulierte oder nach einem Neustart veraltete Tokens INVALID_ARGUMENT. Neue Sitzungen während einer Pagination werden erst beim nächsten vollständigen Listendurchlauf sichtbar. Da Sitzungen weder gelöscht noch geändert werden, genügt die Reihenfolge ihrer Einfügung als stabiler Snapshot. Für eine Datenbank wären ein stabiler Sortierschlüssel und ein eigener Snapshot-/Cursor-Mechanismus erforderlich.

Locks schützen die In-Memory-Daten. Die Belegung einer Säule ist atomar. Parallele Reservierungen derselben Säule können daher nicht zwei verschiedenen Sessions erfolgreich zugeordnet werden. Ein erneuter Reserve-Aufruf derselben Session ist erfolgreich und verändert nichts.

Create-Aufrufe sind im Prototyp über einen separaten Lock serialisiert. Wartende Aufrufe prüfen regelmäßig ihre Cancellation. Lesezugriffe und Streams werden dadurch nicht gemeinsam gesperrt. Diese einfache Variante erleichtert die Erklärung, begrenzt aber den Durchsatz. Für größere Systeme wären Locks pro Request/ChargePoint und ein dauerhaftes Idempotenzregister sinnvoll.

## 4. Kommunikationsmuster und Paradigmen

Unary ist für Erstellen, Abrufen, Reservieren, Tarifberechnung und Pagination passend: Jede Anfrage benötigt genau ein direktes Ergebnis. Server-Streaming passt zu WatchMeterValues, weil ein Consumer einen einzelnen Ladevorgang beobachtet und dazu fortlaufend Antworten erhält. Der Provider prüft context.is_active und beendet Wartezeiten über einen Cancellation-Callback.

Client-Streaming wäre für einen echten Ladezähler sinnvoll, der viele Messungen hochlädt und am Ende eine Sammelbestätigung erhält. Diese zusätzliche Hardwarestrecke ist nicht erforderlich und deshalb nicht umgesetzt. Bidirektionales Streaming würde unabhängige Messmeldungen und Steuerkommandos auf derselben Verbindung erlauben. Dafür müsste der Anwendungsfall ein echtes interaktives Protokoll benötigen; hier genügt die einseitige Beobachtung.

Der gRPC-Stream ist an einen konkreten Aufruf gebunden. Er bietet weder persistente Zwischenspeicherung noch Wiederaufnahme anhand eines Offsets. Müssen viele unabhängige Abrechnung-, Analyse- und Alarm-Consumer alle Messungen erhalten, auch wenn sie zeitweise offline sind, wären Broker/Messaging mit getrennten Subscriptions, Aufbewahrung und Replay geeigneter. Diese Anforderungen ähneln dem RabbitMQ-Projekt aus Kapitel 3. Ein Broker ist für die unmittelbare Tarifantwort oder atomare Reservierungsentscheidung dagegen ein zusätzlicher Request/Reply-Umweg.

## 5. Fehlersemantik, Deadlines und Metadaten

INVALID_ARGUMENT bezeichnet unbrauchbare Werte, etwa leere IDs, ungültige UUIDs, negative Preise oder ungültige Pagination. NOT_FOUND bedeutet unbekannte Session oder Ladesäule. FAILED_PRECONDITION bedeutet eine existierende, aber belegte oder gesperrte Säule. UNAVAILABLE wird bei erkanntem Transportausfall eines benötigten Dienstes durch den Session-Service unverändert an den ursprünglichen Consumer weitergegeben. DEADLINE_EXCEEDED wird bei ausgeschöpftem Zeitbudget ebenfalls weitergegeben. Ein Ausfall kann anfangs als Deadline sichtbar werden, solange TCP/gRPC den Verbindungsverlust noch nicht erkannt hat. Die Demo wartet gezielt auf die Erkennung und prüft anschließend UNAVAILABLE.

call_dependency ruft den generierten Stub mit timeout=min(internes Budget, verbleibende Caller-Zeit) auf. Das interne Standardbudget beträgt pro Folgeaufruf 0,5 Sekunden. Der CLI-Consumer setzt standardmäßig 5 Sekunden. Dadurch kann die Aufrufkette das verbleibende Caller-Budget nicht durch einen neuen vollen Timeout verlängern. Python überträgt das Restbudget hier ausdrücklich; es wird nicht auf automatische Propagation vertraut.

Der verzögerte TariffService wartet 2 Sekunden. Bei 0,5 Sekunden Budget entsteht beim Session-Service ein RpcError mit DEADLINE_EXCEEDED. Dieser Status erreicht den CLI-Consumer. Der Tarifprovider bemerkt die Cancellation über einen Callback und beendet seine Wartezeit. Die Reservierung wurde noch nicht aufgerufen. Ein zusätzlicher Integrationstest setzt den ursprünglichen Caller-Timeout auf 0,15 Sekunden und prüft, dass dieses kleinere Budget maßgeblich ist.

Fehler der abhängigen Dienste werden über explizites context.abort transportiert. Unerwartete Downstream-Codes werden als INTERNAL gemeldet und serverseitig protokolliert. Der Consumer fängt RpcError, liest code() und details(), zeigt eine passende Reaktion an und beendet sich bei Fehler mit Exitcode 1. Er führt Create nicht blind mit einer neuen Request-ID erneut aus. Bereits gelieferte Streaming-Elemente bleiben beim Abbruch geliefert; ein abgebrochener Stream wird nicht als vollständig erfolgreich gewertet.

x-correlation-id ist eine technische Aufrufkennung in gRPC Metadata. Jeder Provider liest sie über invocation_metadata, validiert sie und schreibt sie mit dem Methodennamen ins Log. Session und Metering reichen sie an abhängige Dienste weiter. Trailing Metadata liefert die Kennung zusätzlich an den Consumer zurück. Ohne Kennung erzeugt der Provider eine neue UUID. Die fachlichen Requests enthalten diese Information nicht, weil Tracing für unterschiedliche RPCs gleichermaßen gilt und keinen Ladevorgang beschreibt. Die fachliche request_id bleibt davon getrennt und hat eine andere Lebensdauer.

## 6. API-Evolution

Der ursprüngliche Vertragsausschnitt liegt in contracts/original/charging.proto. Der aktuelle vollständige Vertrag liegt in charging.proto. Beide verwenden absichtlich dasselbe Package, weil die Änderungen innerhalb von v1 erfolgen. Nur der aktuelle Vertrag wird für die Anwendung generiert.

Ursprünglicher Ausschnitt:

```proto
message ChargingSession {
  // Unverändert: Felder 1 bis 5.
  string driver_name = 6;
}
```

Weiterentwickelter Ausschnitt:

```proto
message ChargingSession {
  // Unverändert: Felder 1 bis 5.
  reserved 6;
  reserved "driver_name";
  string customer_id = 7;
}
```

Änderung 1 entfernt driver_name. Nummer 6 und Name driver_name bleiben reserviert, damit niemand sie versehentlich für andere Daten verwendet. Änderung 2 ergänzt customer_id mit neuer Nummer 7. Ein leerer Wert bedeutet nicht angegeben; neue Consumer dürfen ihn deshalb nicht verlangen.

Alte Consumer können neue Binärnachrichten lesen und ignorieren Feld 7. Neue Consumer können alte Binärnachrichten lesen und erkennen für customer_id den leeren Default. Die Tests prüfen beide Richtungen mit tatsächlich serialisierten Messages und getrennten Descriptor-Pools. Sie prüfen außerdem, dass unbekannte Felder im binären Roundtrip erhalten bleiben und Nummer sowie Name reserviert sind.

Binärkompatibilität ersetzt keine fachliche Kompatibilität: Ein alter Consumer, der driver_name zwingend benötigt, bekommt von neu erzeugten Ressourcen keinen Namen mehr. Vor einem realen Rollout müsste diese Nutzung zuerst auslaufen. reserved schützt vor Wiederverwendung, stellt die entfernte Funktion aber nicht wieder her. Ein JSON-Zwischenschritt kann unbekannte Felder verlieren; diese Tests versprechen daher ausdrücklich Binärkompatibilität und keine uneingeschränkte JSON-/Quellcodekompatibilität. Bestehende RPC-Namen und Feldtypen bleiben unverändert.

## 7. Konsistenz und Grenzen

Es gibt keine verteilte Transaktion zwischen Session und Point. Eine verlorene Reserve-Antwort kann bedeuten, dass Point schon belegt ist, Session aber noch keinen abgeschlossenen Vorgang gespeichert hat. Die Session-ID für eine request_id wird deshalb vor dem ersten Folgeaufruf gespeichert. Eine Wiederholung mit derselben Request-ID nutzt dieselbe Session-ID; die idempotente Belegung erkennt sie wieder. Nach erfolgreicher Speicherung liefert Replay dieselbe Ressource und dasselbe Preisangebot.

Diese Zusage gilt nur, solange die zustandsführenden Prozesse ihren Speicher behalten. Ein Session-Neustart verliert Idempotenzregister, Sitzungen und Tokens. Ein Point-Neustart verliert Belegungen. Die Demo stellt die bestehende CP-001-Belegung nach dem absichtlichen Point-Neustart ausdrücklich wieder her, bevor sie fortfährt. Das ist eine sichtbare Demo-Reparatur und kein implementiertes Reconciliation-Verfahren. Für Produktion wären persistente Reservierungen, Idempotenz, Ausgleichsprozesse und eine Strategie für verwaiste Belegungen notwendig.

Anzahl der Sitzungen und Idempotenzschlüssel sind im Prototyp nicht begrenzt. 16 Worker je Dienst und maximal 64 parallele RPCs begrenzen nur die gleichzeitige Bearbeitung. Lange Streams können Worker binden. Für viele Beobachter wären grpc.aio und eine bewusste Streamkapazität sinnvoll. Messwerte werden nicht gespeichert oder an Hardware gesendet. TLS, Authentifizierung, Zugriffsschutz für SetTariff und Abschluss/Freigabe aktiver Ladevorgänge sind weitere Ausbauschritte.

## 8. Zuordnung zur Bonusaufgabe

Abschnitt 2.1: charging.proto und session.py bieten providervergebene IDs, Enum, Tarifsnapshot, Create, Get, List mit Pagination und GetSessionTariff.

Abschnitt 2.2: charge_point.py bietet Get und Reserve, zwei Dienste kommunizieren bei Create. Locks verhindern doppelte Belegung.

Abschnitt 2.3: tariff.py und metering.py ergänzen zwei eigenständige Provider, Unary und Server-Streaming werden praktisch eingesetzt. Abschnitt 4 begründet die Muster und den Vergleich mit Messaging.

Abschnitt 2.4: common.call_dependency, context.abort in den Providern und client.describe_error bilden fachliche sowie technische Fehler konsistent ab.

Abschnitt 2.5: common.call_dependency propagiert Deadlines und Metadata. demo.py überschreitet eine Deadline gezielt. Logs und Tests belegen die durchgehende Correlation-ID.

Abschnitt 2.6: Historischer und aktueller Vertrag sowie tests/test_evolution.py zeigen Entfernen mit reserved, neues Feld und echte Binärkompatibilität.

Abschnitt 2.7: demo.py und tests/test_system.py überprüfen sieben reproduzierbare Fehlerszenarien einschließlich Dienstausfall und Deadline. RESILIENZ.md beantwortet die sieben geforderten Fragen je Szenario.

Abschnitt 3: VORTRAG.md enthält einen 15-Minuten-Ablauf mit Demo, Codeauswahl und Verteilung auf 4-5 Personen. Die technische Dokumentation lässt sich mit build_documentation.py als PDF erzeugen. Die tatsächliche Gruppenpräsentation und Moodle-Abgabe führt die Gruppe selbst durch.

## 9. Bezug zu den Skriptvorlagen

Kapitel 5, Folie 58: Codegenerierung mit grpc_tools.protoc, entsprechende Umsetzung in generate.py.

Kapitel 5, Folien 59-60: Servicer, ThreadPoolExecutor, Channel und Stub, umgesetzt in server.py und client.py.

Kapitel 5, Folien 61 und 64-69: Metadata, Statuscodes, context.abort, Deadlines, Cancellation und RpcError, umgesetzt in common.py und den Providern.

Kapitel 5, Folien 73-77: Auswahl der Kommunikationsmuster und Server-Streaming mit yield, umgesetzt in metering.py.

Kapitel 5, Folien 26 und 34-39: fachliche Benennung, Geldtypen, Feldnummern, reserved und unbekannte Felder, umgesetzt im Vertrag und den Evolutionstests. Die Foliennummern entsprechen den im Skript aufgedruckten Nummern und können von den PDF-Seitennummern abweichen.
