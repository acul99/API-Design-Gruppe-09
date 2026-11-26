# Reproduzierbare Fehlerszenarien

Ausführung aus Projekt_2: `.\.venv\Scripts\python.exe demo.py`. Die Demo startet eigene vier Dienstprozesse auf dynamischen Ports und beendet sie auch bei einem Fehler. Ein erwarteter Fehler zählt nur dann als erfolgreich geprüft, wenn der Consumer exakt den vorgesehenen Status erhält. Die Demo schreibt das tatsächliche Ergebnis nach output/demo/ergebnisse.json. Die Logs enthalten die Kennung gruppe09-demo.

## 1. Unbekannter Ladevorgang

1. Auslöser: GetChargingSession mit session_id=unbekannt.
2. Entstehung: ChargingSessionService findet keinen Eintrag.
3. Ursprungscode: NOT_FOUND durch context.abort.
4. Beim Consumer: NOT_FOUND.
5. Reaktion: RpcError abfangen, fehlende Ressource anzeigen, ID korrigieren. Kein automatischer Retry.
6. Andere Dienste: kein Folgeaufruf, kein Zustand verändert.
7. Weiterbetrieb: unverändert möglich, eine bekannte Session wird anschließend erfolgreich abgerufen.

## 2. Unbekannte Ladesäule

1. Auslöser: CreateChargingSession mit CP-999 und gültiger Request-UUID.
2. Entstehung: ChargePointService findet die Säule beim Reservieren nicht.
3. Ursprungscode: NOT_FOUND.
4. Beim Consumer: Session reicht NOT_FOUND über call_dependency weiter.
5. Reaktion: Säulen-ID korrigieren, für eine fachlich andere Anfrage eine neue Request-ID verwenden.
6. Andere Dienste: TariffService hat bereits ein unverbindliches Angebot erzeugt. Es wird keine Säule belegt und keine Session gespeichert. Der Idempotenzschlüssel bleibt als begonnene Anfrage im Speicher.
7. Weiterbetrieb: normale Create-Aufrufe auf vorhandene freie Säulen funktionieren.

## 3. Ungültige Eingabe

1. Auslöser: CreateChargingSession mit leerer charge_point_id.
2. Entstehung: Eingangsvalidierung im Session-Service.
3. Ursprungscode: INVALID_ARGUMENT.
4. Beim Consumer: INVALID_ARGUMENT.
5. Reaktion: Fehlermeldung anzeigen und Eingabe korrigieren. Keine unveränderte Wiederholung.
6. Andere Dienste: werden nicht aufgerufen, kein Zustand geändert.
7. Weiterbetrieb: unmittelbar möglich. Die Tests prüfen zusätzlich ungültige UUIDs, Preise, Tokens, Seitengrößen und Streamingparameter.

## 4. Bereits belegte Ladesäule

1. Auslöser: CP-001 wird erfolgreich belegt. Danach kommt ein anderer Create-Aufruf mit neuer Request-ID für dieselbe Säule.
2. Entstehung: ChargePointService erkennt OCCUPIED mit einer anderen Session-ID.
3. Ursprungscode: FAILED_PRECONDITION.
4. Beim Consumer: FAILED_PRECONDITION über den Session-Service.
5. Reaktion: andere freie Säule wählen. Eine Wiederholung derselben bereits erfolgreichen Anfrage mit ursprünglicher Request-ID ist dagegen ein erfolgreicher Replay.
6. Andere Dienste: das neue unverbindliche Tarifangebot wird verworfen. Die bestehende Belegung und Sitzung bleiben erhalten, eine zweite Sitzung wird nicht angelegt.
7. Weiterbetrieb: andere Säulen funktionieren weiter. Ein Nebenläufigkeitstest prüft, dass von acht konkurrierenden Reservierungen nur eine gewinnt.

## 5. Gesperrte Ladesäule

1. Auslöser: CreateChargingSession für die anfänglich gesperrte CP-006.
2. Entstehung: ChargePointService erkennt BLOCKED.
3. Ursprungscode: FAILED_PRECONDITION.
4. Beim Consumer: FAILED_PRECONDITION.
5. Reaktion: andere Säule wählen, gesperrte Säule nicht durch blinde Retries belasten.
6. Andere Dienste: Session speichert keine neue Ressource, die Sperre bleibt erhalten. Ein zuvor berechnetes Tarifangebot hat keinen Belegungseffekt.
7. Weiterbetrieb: verfügbare Säulen können weiterhin verwendet werden.

## 6. ChargePointService ausgefallen

1. Auslöser: Die Demo beendet den echten Point-Prozess, bevor Session die CP-002 für eine neue Session reserviert.
2. Entstehung: Die gRPC-Transportschicht des Session-Consumers kann den Point-Provider nicht erreichen. Der ausgefallene Provider selbst kann keine Fehlerantwort senden.
3. Ursprungscode: nach erkannter Nichterreichbarkeit UNAVAILABLE. Während TCP-Fehlererkennung kann zunächst DEADLINE_EXCEEDED auftreten. wait_for_unavailable prüft diese Übergangsphase begrenzt und verwendet dabei unverändert dieselbe Request-ID.
4. Beim ursprünglichen Consumer: die anschließend gemessene Ausfallanfrage erhält UNAVAILABLE. Session reicht den technischen Fehler weiter.
5. Reaktion: Consumer zeigt Dienst nicht verfügbar, erhält seine Request-ID und kann nach Wiederanlauf denselben Aufruf erneut ausführen. Die Demo führt diesen Replay nach Neustart gezielt aus. Für die kurze lokale Vorführung sind die Channel-Reconnect-Pausen auf 100-500 ms begrenzt, Consumer-Retries in reconnect_call auf sechs Sekunden.
6. Andere Dienste: Tarifberechnung bleibt möglich, aber Session legt keinen abgeschlossenen Vorgang an. Bestehende Sessions bleiben abrufbar. Da Point seinen In-Memory-Zustand verliert, stellt die Demo die bereits bekannte Belegung von CP-001 ausdrücklich erneut her. Ohne diese Reparatur wäre CP-001 nach dem isolierten Neustart fälschlich wieder frei.
7. Weiterbetrieb: CP-002 wird nach Neustart mit derselben Request-ID erfolgreich belegt. Die bestehende Session ist weiter lesbar. Dies zeigt Wiederverbindung, aber keine dauerhafte dienstübergreifende Wiederherstellung von Daten.

## 7. Tarif überschreitet die Deadline

1. Auslöser: Die Demo startet TariffService mit delay_seconds=2 und erstellt eine Session für CP-003. Session erlaubt dem internen Tarif-RPC nur 0,5 Sekunden.
2. Entstehung: Das Deadline-Budget des ausgehenden Calls im Session-Service läuft ab, während Tariff wartet.
3. Ursprungscode: DEADLINE_EXCEEDED vom gRPC-Client des Session-Service. Tariff beobachtet den Abbruch und beendet die verzögerte Arbeit.
4. Beim ursprünglichen Consumer: Session überträgt DEADLINE_EXCEEDED mit Fehlerbeschreibung. Der ursprüngliche Consumer besitzt vier Sekunden Gesamtbudget, daher ist in dieser Demo das interne Budget der Auslöser.
5. Reaktion: Der Consumer fängt RpcError ab und zeigt eine Zeitüberschreitung. Nach normalem Tarif-Neustart wiederholt die Demo die Anfrage mit unveränderter Request-ID. Sie wiederholt Deadline-Fehler nicht automatisch.
6. Andere Dienste: ReserveChargePoint wurde noch nicht aufgerufen. Die Demo liest CP-003 aus und prüft AVAILABLE. Es gibt keine abgeschlossene Session für die fehlgeschlagene Erstellung. Bestehende Sitzungen und deren gespeicherte Tarife funktionieren weiter.
7. Weiterbetrieb: nach Tarif-Neustart erfolgreich, dieselbe Request-ID ergibt genau einen Ladevorgang. Ein Test mit nur 0,15 Sekunden Caller-Budget prüft zusätzlich die Begrenzung durch die verbleibende äußere Deadline.

## Zusätzlicher Test: Stream-Cancellation

Der Consumer öffnet WatchMeterValues, liest ein Element und ruft cancel auf. Sein nächster Leseversuch endet mit CANCELLED. Der Provider erkennt die Cancellation und beendet die Wartezeit. Ein neuer Stream für dieselbe Session liefert anschließend wieder Messwerte. Dieser Test steht in tests/test_system.py. Messwerte sind keine persistierten Ereignisse; die Sequenz startet je Stream neu. Der Test verspricht daher keine lückenlose Wiederaufnahme.

## Abgrenzung von Erfolgsnachweisen

Die Demo verwendet echte Prozesse und echte RPCs. Dynamische Ports vermeiden Konflikte mit einem parallel laufenden normalen System. Die Wiederanlaufhilfe wiederholt ausschließlich UNAVAILABLE bei Reads bzw. Create mit derselben Request-ID und nur innerhalb ihres Zeitlimits. Fachliche Fehler oder tatsächliche Deadline-Fehler werden nicht still wiederholt. Alle Fehlerprüfungen scheitern, wenn ein unerwarteter Status oder eine unerwartet erfolgreiche Antwort auftritt.
