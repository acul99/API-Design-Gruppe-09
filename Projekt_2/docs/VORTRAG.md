# Gruppenpräsentation: 15 Minuten einschließlich Live-Demo

Die Aufgabe bewertet die Erklärung der Architektur und Entwurfsentscheidungen sowie die Live-Demo. Dieser Ablauf ist ein Vortragsleitfaden. Die bestehende Bachelorarbeits-PowerPoint wurde nicht als Vorlage verwendet, weil sie keine fachliche Vorlage für die Bonusaufgabe darstellt. Die druckbare Projektdokumentation ist Begleitmaterial; die Gruppe kann daraus ihre Präsentationsfolien zusammenstellen und als PDF in Moodle abgeben.

## Zeit und Rollen

| Zeit | Person bei 5 Mitgliedern | Inhalt |
| --- | --- | --- |
| 0:00-1:00 | A | Szenario und Ziel: vier Dienste für einen Ladevorgang |
| 1:00-3:00 | A | Servicegrenzen, Create-Kette und Doppelrolle von Session |
| 3:00-5:00 | B | Protobuf-Vertrag, IDs, Geldtypen, Enums, Pagination |
| 5:00-6:30 | B | Vertragsentwicklung mit original, reserved und customer_id |
| 6:30-8:30 | C | Unary, Streaming, Messaging-Abgrenzung und Metering-Code |
| 8:30-10:00 | D | Deadline-Code, Restbudget, Correlation-ID und Statussemantik |
| 10:00-14:00 | E | Live-Demo: Normalfall, Fehler, Dienstneustart, Deadline, Weiterbetrieb |
| 14:00-15:00 | C und D | Grenzen, Herausforderungen und Verbesserungen |

Bei vier Personen übernimmt D zusätzlich die Demo. Jede Person erklärt mindestens eine eigene Entscheidung. Die Demo läuft technisch in wenigen Sekunden; die vier Minuten enthalten bewusst die Erklärung der beobachteten Statuscodes und der Zustandsänderungen.

## Vorbereitung

1. Im Projektordner Dependencies installieren und generate.py ausführen, falls sich der Vertrag geändert hat.
2. Einmal `python -m unittest discover -s tests -v` aus der Projektumgebung ausführen.
3. Einmal `python demo.py` vorführen und output/demo/ergebnisse.json prüfen.
4. Ein Terminal mit gut lesbarer Schrift im Ordner Projekt_2 öffnen. Das Repository und docs/ARCHITEKTUR.md bereithalten.
5. Falls manuelle Consumer-Befehle gezeigt werden sollen: start.py in einem eigenen Terminal starten. Die automatische Demo benötigt dies nicht und nutzt eigene Ports.

## Drei technische Ausschnitte

### 1. Vertrag und kompatible Weiterentwicklung

charging.proto öffnen und ChargingSession zeigen. Die Felder 1-5 bleiben unverändert. driver_name aus contracts/original/charging.proto entfällt; reserved 6 und reserved driver_name verhindern Wiederverwendung. customer_id erhält Nummer 7. Erklären: Binärkompatibilität ist gegeben, ein Consumer mit fachlich zwingendem driver_name muss trotzdem angepasst werden. Die Tests serialisieren alte und neue Messages tatsächlich in beide Richtungen.

### 2. Service als Provider und Consumer

session.py, CreateChargingSession und common.py, call_dependency zeigen. Den Ablauf Tarif vor Belegung erklären. Der Folgeaufruf nutzt den kleineren Wert aus internem Zeitbudget und Caller-Restzeit. Die Correlation-ID läuft in Metadata mit. Ein RpcError wird anhand seines Statuscodes weitergegeben. Die Request-ID verhindert bei wiederholtem Create eine zweite Session; sie gehört im Unterschied zur Tracing-Kennung in die fachliche Anfrage.

### 3. Streaming und Cancellation

metering.py, WatchMeterValues zeigen: Session prüfen, mehrere MeterValue mit yield senden, danach context.is_active und das Cancellation-Event beachten. Ein Server-Stream genügt, weil nur Messwerte zum Beobachter fließen. Für viele unabhängige, offlinefähige Empfänger wären Broker mit Aufbewahrung und Replay geeigneter.

## Live-Demo mit Kommentar

```powershell
.\.venv\Scripts\python.exe demo.py
```

Beim Start erläutern: Die Demo startet vier voneinander getrennte Prozesse. Sämtliche Aufrufe nutzen gRPC. Stubs werden aus dem Vertrag generiert.

Create und Replay: Eine providervergebene Session-ID wird ausgegeben. Der Replay erzeugt dieselbe Ressource. Anschließend kommen drei Messwerte per Server-Streaming. Energie ist auf ganze Wh gerundet; bei kurzen Intervallen können die ersten Werte noch 0 Wh sein.

Fachliche Fehler: NOT_FOUND für unbekannte Session und Säule, INVALID_ARGUMENT für fehlende Daten sowie FAILED_PRECONDITION für belegt und gesperrt. Jeder Fehler wird am Consumer als RpcError erkannt.

Dienstausfall: Der Point-Prozess wird tatsächlich beendet. Die Demo prüft nach erkannter Nichterreichbarkeit UNAVAILABLE. Darauf folgt ein echter Neustart und ein erfolgreicher Replay mit derselben Request-ID. Darauf hinweisen, dass In-Memory-Belegungen beim isolierten Point-Neustart verloren gehen und die Demo die bestehende Belegung deshalb ausdrücklich wiederherstellt.

Deadline: Der Tarifprovider wird mit zwei Sekunden Verzögerung gestartet. Session begrenzt den Folgeaufruf auf 0,5 Sekunden. DEADLINE_EXCEEDED erreicht den Consumer. CP-003 bleibt frei, weil Reserve erst nach erfolgreichem Tarif aufgerufen würde. Nach Reparatur funktioniert die Wiederholung.

Zum Schluss: neue Tarife ändern keine alten Preisangebote. Pagination liefert zwei Seiten. Ergebnisdatei und Service-Logs mit gruppe09-demo zeigen, dass die Prüfungen und Metadatenverarbeitung tatsächlich stattgefunden haben.

## Kernpunkte für das Fazit

gRPC abstrahiert die Übertragung, aber nicht den Netzwerkfehler. Deadline-Propagation und konsistente Fehlersemantik müssen ausdrücklich Teil der Implementierung sein. Die vier getrennten Dienste machen Teilausfälle sichtbar. Eine Request-ID und idempotente Reserve-Operation entschärfen Antwortverluste innerhalb einer Prozesslebensdauer.

Die Lösung ist ein lokaler In-Memory-Prototyp. Produktionsreife verlangt persistente Zustände, Wiederherstellung nach Teilneustarts, TLS und Zugriffsschutz. Eine Streaming-Verbindung bietet keine Brokerzustellung oder dauerhaften Replay. Hohe Streamzahlen würden außerdem eine andere Worker-/Async-Strategie verlangen.

## Quellen für die Folien

Bereitgestellte Bonusaufgabe 2, Abschnitte 2.1-2.7 und 3. Kapitel 5 des Skripts von Prof. Dr. Sebastian Bindick: Folien 26, 34-39, 58-61 und 64-77. Technische Aussagen zur konkreten Umsetzung anhand des Projektcodes und der ausgeführten Tests belegen. Die Namen der Gruppenmitglieder und der tatsächliche Vortragstermin sind von der Gruppe zu ergänzen.
