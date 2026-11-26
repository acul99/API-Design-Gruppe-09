# Bonusaufgabe 2: Verteiltes Lademanagement

Vier eigenständige Python-Prozesse kommunizieren über gRPC und Protocol Buffers. Die Implementierung folgt dem Python-Muster aus Kapitel 5: `.proto`, generierte Messages/Stubs, `Servicer`, `ThreadPoolExecutor`, Channels, `context.abort`, `timeout`, Metadata und ein Generator für Server-Streaming.

## Installation und Start (PowerShell)

Python ab 3.11, empfohlen 3.12. Alle Befehle in diesem Ordner ausführen:

```powershell
cd D:\Programming\API-Design-Gruppe-09\Projekt_2
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe generate.py
.\.venv\Scripts\python.exe start.py
```

Die lokale `.venv` ist bereits eingerichtet. Generierte Dateien sind enthalten; nach Änderungen an `charging.proto` erneut `generate.py` ausführen. Der Generator funktioniert unabhängig vom aktuellen Arbeitsverzeichnis. `start.py` startet alle Dienste auf Loopback und beendet sie mit Strg+C. Logs mit Correlation-IDs liegen unter `output/logs/`. Bei Portkonflikten zunächst den betreffenden eigenen Dienst beenden oder die Dienste einzeln auf anderen Ports starten.

| Dienst | Port | Verantwortung |
| --- | --- | --- |
| ChargingSessionService | 50051 | Erstellen, Abrufen, Pagination, zugeordneter Tarif |
| ChargePointService | 50052 | Verfügbarkeit und atomare Belegung |
| TariffService | 50053 | Preisangebote und Änderung des aktuellen Preises |
| MeteringService | 50054 | Fortlaufende simulierte Messwerte einer Sitzung |

## Consumer bedienen

In einem zweiten Terminal:

```powershell
.\.venv\Scripts\python.exe client.py --correlation-id vortrag-09 create CP-001 --customer-id kunde-09
.\.venv\Scripts\python.exe client.py list --page-size 1
.\.venv\Scripts\python.exe client.py point CP-001
.\.venv\Scripts\python.exe client.py set-price 550000
```

`create` gibt zuerst die Request-ID und dann die erstellte Ressource einschließlich ihrer vom Provider vergebenen `id` aus. Diese Session-ID für die nächsten Befehle verwenden:

```powershell
$sessionId = 'SESSION-ID-AUS-DER-AUSGABE'
.\.venv\Scripts\python.exe client.py get $sessionId
.\.venv\Scripts\python.exe client.py tariff $sessionId
.\.venv\Scripts\python.exe client.py watch $sessionId --count 5 --interval-ms 500
.\.venv\Scripts\python.exe client.py --timeout 60 watch $sessionId --count 0
```

`--count 0` streamt bis zum Abbruch oder bis zur Client-Deadline. Strg+C bricht den Stream ab. Bei einer weiteren Seite den `next_page_token` unverändert an `list --page-token 'TOKEN'` übergeben. Der leere Token beendet die Pagination.

Für einen sicheren erneuten Create-Aufruf **dieselbe ausgegebene Request-ID und dieselben Eingaben** verwenden:

```powershell
.\.venv\Scripts\python.exe client.py create CP-001 --customer-id kunde-09 --request-id 'REQUEST-UUID-AUS-DER-AUSGABE'
```

Eine neue Request-ID bezeichnet einen neuen Vorgang und scheitert an einer schon belegten Säule. CP-001 bis CP-005 sind anfangs verfügbar, CP-006 ist gesperrt. Reservieren bedeutet hier unmittelbar belegen; eine Sitzung bleibt bis zum Neustart aktiv. Ein Stop-/Freigabeprozess gehört nicht zu diesem Prototyp.

## Reproduzierbare Live-Demo und Tests

```powershell
.\.venv\Scripts\python.exe demo.py
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Die Demo benötigt **kein laufendes `start.py`**. Sie startet und beendet eigene Dienstprozesse auf dynamischen Ports, beendet tatsächlich den ChargePointService und verzögert tatsächlich den TariffService. Sie überprüft sieben Fehlerszenarien sowie Streaming, Wiederanlauf, Tarifwechsel, Idempotenz und Pagination. Erfolg und beobachtete Fehlercodes stehen in `output/demo/ergebnisse.json`, die vier Dienstlogs daneben. Eine fehlgeschlagene Prüfung beendet das Programm mit Fehler.

Die Tests verwenden echte lokale gRPC-Verbindungen zu vier Prozessen, keine ersetzten Stubs. Zusätzlich prüfen Vertragsentwicklungstests die Binärkompatibilität zwischen historischem und aktuellem Schema in getrennten Descriptor-Pools. Benötigt wird nur die Standardbibliothek zusätzlich zu den Projektabhängigkeiten.

## Dienste einzeln starten

Für eine manuelle Ausfalldemo vier Terminals verwenden. Die Supervisor-Variante `start.py` beendet bei Ausfall eines Kindes das Gesamtsystem; `demo.py` steuert Ausfälle gezielt selbst.

```powershell
.\.venv\Scripts\python.exe server.py point
.\.venv\Scripts\python.exe server.py tariff
.\.venv\Scripts\python.exe server.py session --dependency-timeout 0.5
.\.venv\Scripts\python.exe server.py metering
```

Für eine absichtliche Zeitüberschreitung nur den TariffService beenden und verzögert neu starten:

```powershell
.\.venv\Scripts\python.exe server.py tariff --delay-seconds 2
```

Danach `create CP-002` aufrufen: `DEADLINE_EXCEEDED`, kein neuer Ladevorgang und keine Belegung durch diese Tarifabfrage. Zum Fortsetzen den TariffService normal neu starten und Create mit derselben Request-ID wiederholen. Während der Wiederverbindung kann vorübergehend `UNAVAILABLE` auftreten. Bereits gespeicherte Sitzungen bleiben im Session-Prozess abrufbar.

## Dateien und Nachweise

| Datei | Inhalt |
| --- | --- |
| `charging.proto` | Aktueller Vertrag aller vier Dienste |
| `contracts/original/charging.proto` | Historischer Vertragsausschnitt vor zwei Änderungen |
| `charging_pb2.py`, `charging_pb2_grpc.py` | Generierte Messages und Stubs, nicht manuell bearbeiten |
| `session.py`, `charge_point.py`, `tariff.py`, `metering.py` | Fachliche Provider-Implementierungen |
| `common.py` | Fehlerweitergabe, Metadata, Deadline-Propagation, Cancellation |
| `server.py`, `runtime.py`, `start.py` | Einzelprozesse und gemeinsamer Lebenszyklus |
| `client.py`, `demo.py` | CLI-Consumer und überprüfte Live-Demo |
| `tests/` | System- und Kompatibilitätstests |
| `docs/ARCHITEKTUR.md` | API-Entscheidungen, Anforderungszuordnung, Fehlersemantik und Grenzen |
| `docs/RESILIENZ.md` | Alle sieben Fragen je Fehlerszenario |
| `docs/VORTRAG.md` | Ablauf für 15 Minuten und Verteilung auf 4-5 Personen |
| `docs/Projektdokumentation.pdf` | Druckbare technische Dokumentation zur Vorbereitung |

## Bewusste Grenzen

In-Memory-Prototyp mit simulierten Messwerten, ohne Datenbank, TLS, Authentifizierung oder Hardwareanbindung. Die Adminoperation `SetTariff` und die interne Belegungsoperation setzen vertrauenswürdige lokale Consumer voraus. Ein Neustart eines einzelnen zustandsführenden Dienstes kann Inkonsistenzen erzeugen. Die Demo zeigt und behandelt dies ausdrücklich; dauerhaftes Reconciliation und verteilte Transaktionen sind nicht implementiert. Für einen sauberen Neustart alle vier Dienste gemeinsam neu starten. Die vorhandene `Bachelorarbeit_Zwischenstand.pptx` gehört nicht zu dieser Implementierung und wurde nicht verändert.

Fachliche Grundlage: bereitgestellte Bonusaufgabe 2, Abschnitte 2.1-2.7. Technische Vorlage: Kapitel 5, insbesondere Folien 26, 34-39, 58-61 und 64-77 (Foliennummern im Skript). Die lokale Lösung ergänzt diese Beispiele um Thread-Sicherheit, wiederholbare Erstellung und überprüfte Fehlerszenarien.

Die PDF-Dokumentation wird aus den drei Markdown-Dateien in docs erzeugt. Nur für ihre Neuerstellung ist zusätzlich `reportlab` erforderlich: `python -m pip install reportlab`, danach `python docs/build_documentation.py`. Die gRPC-Anwendung benötigt diese zusätzliche Bibliothek nicht.
