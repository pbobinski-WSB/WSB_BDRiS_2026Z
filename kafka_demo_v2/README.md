# Apache Kafka – demonstracja do wykładu 4 BDRiS (v3)

Przykład wykorzystuje te same symulowane pomiary temperatury co demonstracja RabbitMQ.
Pokazuje jednak **trwały log zdarzeń** z partycjami i niezależnymi grupami konsumentów.
Przekazane wcześniej pliki bazowały na ZooKeeperze. Ta wersja działa w trybie **KRaft**.

Wersje: Apache Kafka 4.3.2, Kafbat UI 1.5.0, kafka-python 3.0.13. Python 3.10+.

## 0. Aktualizacja działającej wersji v2 (Windows PowerShell)

**Jeżeli masz już uruchomiony broker, utworzone tematy oraz środowisko .venv,
wykonaj tę ścieżkę zamiast instalacji od zera z pkt 1.**

Wersja v3 odpowiada na dwa problemy zgłoszone podczas próby:

- Oprogramowanie klienckie na hoście oraz adres HOST reklamowany przez brokera
  używają teraz tego samego adresu IPv4: `127.0.0.1:9092`.
  Adres wewnątrz sieci Compose pozostaje `kafka:29092`.
- Kafbat UI jest pobierany z Docker Hub jako `kafbat/kafka-ui:v1.5.0`,
  a uruchamianie panelu jest opcjonalne (profil `ui`).

### 0a. Podmień pliki, nie usuwając danych

1. Zatrzymaj uruchomione skrypty Python (Ctrl+C).
2. Rozpakuj zawartość ZIP bezpośrednio do **dotychczasowego katalogu v2**
   (tam, gdzie znajduje się obecny docker-compose.yml). Zastąp pliki źródłowe.
   Pozostaw .venv i inne własne pliki. Jeżeli zmieniałeś lokalne mapowania portów
   lub inne ustawienia Compose, zachowaj te zmiany.
3. Uruchom PowerShell w tym samym katalogu, z tą samą nazwą projektu Compose
   (jeżeli wcześniej była ustawiona np. przez -p lub COMPOSE_PROJECT_NAME).

```powershell
docker compose config
docker compose ps -a
docker compose up -d --wait kafka
docker compose ps
docker compose exec -T kafka printenv KAFKA_ADVERTISED_LISTENERS
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
Test-NetConnection 127.0.0.1 -Port 9092
```

Compose odtworzy kontener brokera ze zmienioną konfiguracją. Broker będzie
przez krótki czas niedostępny, ale nazwany wolumen `kafka_data` pozostanie.
Nie używaj `docker compose down -v` i nie zmieniaj nazwy projektu.

Oczekiwane wyniki:

- Wartość zmiennej: `INTERNAL://kafka:29092,HOST://127.0.0.1:9092`.
- Na liście tematów: `temperatury` i `temperatury.DLT`.
- W teście TCP: `TcpTestSucceeded : True`.

### 0b. Weryfikuj działanie Pythona, a nie tylko portu

W każdym używanym oknie PowerShell usuń ewentualne stare nadpisanie adresu
przez zmienną środowiskową:

```powershell
Remove-Item Env:KAFKA_BOOTSTRAP_SERVERS -ErrorAction SilentlyContinue
.\.venv\Scripts\python.exe -c "from common import BOOTSTRAP_SERVERS; print(BOOTSTRAP_SERVERS)"
.\.venv\Scripts\python.exe producer.py --sensor sensor-01 --count 1
```

Oczekiwany adres: `['127.0.0.1:9092']`. Producent musi wypisać wiersz
`CONFIRM | temperatury[...]` wraz z partycją i offsetem. To rzeczywista
próba zapisu (dodaje jeden prawidłowy pomiar do zachowanej historii).

> Połączenie TCP lub wykrycie wersji brokera nie wystarcza: klient po połączeniu
> wstępnym otrzymuje metadane zawierające reklamowane adresy brokerów.
> Jeśli te adresy są błędne, kolejny etap komunikacji może zakończyć się
> KafkaTimeoutError mimo poprawnego połączenia wstępnego.

### 0c. Panel UI — dopiero po poprawnym teście producenta

```powershell
docker compose --profile ui pull kafka-ui
```

Jeśli pobranie obrazu się powiedzie:

```powershell
docker compose --profile ui up -d --no-deps kafka-ui
docker compose --profile ui ps
```

Otwórz http://127.0.0.1:8080. Jeżeli pobranie obrazu się nie powiedzie,
pomiń panel i kontynuuj ćwiczenia A–F, korzystając z poleceń CLI z pkt 4.

Po aktualizacji nie trzeba ponownie tworzyć tematów ani instalować pakietów,
jeśli istnieją i działają. Przejdź do scenariusza A.

## 1. Instalacja od zera (Windows PowerShell)

Ten punkt dotyczy nowej instalacji. Jeśli aktualizujesz istniejące demo,
wróć do pkt 0.

Rozpakuj ZIP do katalogu. Zatrzymaj poprzednie demo Kafki w jego katalogu
(np. `docker compose --profile ui down`), jeśli nadal zajmuje porty 9092 lub 8080.
Nie usuwaj starych danych, jeśli ich potrzebujesz.

W katalogu nowej demonstracji, gdzie znajduje się docker-compose.yml:

```powershell
docker compose config
docker compose up -d --wait kafka
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --version
```

Utwórz jawnie temat danych (3 partycje, retencja 7 dni) i temat błędów (1 partycja).

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic temperatury --partitions 3 --replication-factor 1 --config retention.ms=604800000 --config cleanup.policy=delete
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic temperatury.DLT --partitions 1 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic temperatury
```

Zainstaluj zależności w nowym środowisku Python:

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Sprawdź połączenie według pkt 0b, a następnie uruchom opcjonalnie Kafbat UI
według pkt 0c. Panel: http://127.0.0.1:8080

- Dashboard: klaster **Lokalna Kafka (KRaft)**, jeden broker.
- Topics: `temperatury` i `temperatury.DLT`.
- W temacie `temperatury` wybierz Partitions lub Messages.

Jeżeli port 8080 zajmuje np. Airflow, zmień w pliku Compose wyłącznie mapowanie
`127.0.0.1:8080:8080` na `127.0.0.1:8081:8080` i otwórz http://127.0.0.1:8081.
Adres brokera w Pythonie nadal pozostaje 127.0.0.1:9092, a adres w kontenerach to kafka:29092.

Porty wystawiono wyłącznie na lokalny interfejs. Brak TLS, uwierzytelniania i replikacji —
to środowisko dydaktyczne, nie produkcyjne.

## 2. Scenariusz do pokazania studentom (15–20 min)

Otwórz osobne okna PowerShell w tym samym katalogu. Polecenia zakładają nowe grupy; log może już zawierać rekordy, np. z testu 0b.
W każdym oknie usuń stare nadpisanie KAFKA_BOOTSTRAP_SERVERS, zgodnie z pkt 0b.
Jeśli powtarzasz ćwiczenie, liczniki będą większe; w testach nowych grup
użyj nieużywanego identyfikatora (np. sufiksu -2).

### A. Najpierw log, potem konsument — oraz partycjonowanie

Nie uruchamiaj jeszcze żadnego konsumenta.

```powershell
.\.venv\Scripts\python.exe producer.py --count 18 --interval 0.2
```

Producent wypisuje potwierdzone publikacje (CONFIRM) z numerem partycji i offsetem.
Klucz rekordu to sensorId. Dziewięć identyfikatorów czujników w cyklu rozkłada dane
na wszystkie trzy partycje przy domyślnym partycjonerze.

W Kafbat UI wybierz `temperatury` → Partitions oraz Messages (lub użyj CLI z pkt 4). Pokaż, że rekordy są już
w logu, nawet bez konsumenta. Wybierz odczyt od początku i sprawdź klucz, treść, offset i partycję.

Dodatkowo opublikuj trzy odczyty z jednym kluczem:

```powershell
.\.venv\Scripts\python.exe producer.py --sensor sensor-01 --count 3 --interval 0.2
```

Powinny trafić do tej samej partycji z rosnącymi offsetami. Kolejność zapisu obowiązuje
w obrębie partycji, nie globalnie w obrębie tematu. Zwiększenie liczby partycji może zmienić
przypisanie klucza.

Producent jawnie używa `acks="all"` i `enable_idempotence=True`. Potwierdzenie oznacza
sukces zapisu według konfiguracji ISR; tu istnieje tylko jedna replika. Idempotencja
producenta ogranicza duplikaty spowodowane jego ponowieniami, nie daje exactly-once
dla całej aplikacji ani biznesowego efektu konsumenta.

### B. Grupa konsumentów, partycje i lag

W pierwszym oknie:

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-analityczna-1 --name C1 --delay 2
```

W drugim oknie:

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-analityczna-1 --name C2 --delay 2
```

Poczekaj na przydział partycji wypisywany w konsoli. W trzecim oknie opublikuj kolejne pomiary:

```powershell
.\.venv\Scripts\python.exe producer.py --count 36 --interval 0.1
```

Sprawdź grupę konsumentów w panelu oraz w terminalu:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group grupa-analityczna-1
```

Co omówić:
- Każda partycja ma maksymalnie jednego aktywnego konsumenta w tej grupie.
- C1 i C2 dostają rozłączne zestawy partycji; przy trzech partycjach jeden może dostać dwie.
- Gdy dołącza lub odchodzi konsument, następuje rebalance. Przydział może się zmienić.
- `LOG-END-OFFSET` to pozycja końca logu, `CURRENT-OFFSET` to zatwierdzona pozycja grupy.
- `LAG` = LOG-END-OFFSET minus CURRENT-OFFSET (liczba pozycji offsetów, a nie czas).
  Dla danych w tym prostym topicu jest to w przybliżeniu liczba rekordów do odczytu.
- Po zakończeniu producenta lag powinien stopniowo maleć. Po commit rekord nadal jest w logu.
- W razie potrzeby uruchom C3 oraz C4 w tej samej grupie. Przy trzech partycjach jeden z czterech
  konsumentów będzie bez przydziału. To nie jest work stealing pojedynczych wiadomości jak w RabbitMQ.

Opcjonalne polecenia C3 i C4 (każde w swoim oknie):

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-analityczna-1 --name C3 --delay 2
```

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-analityczna-1 --name C4 --delay 2
```

Po opróżnieniu zaległości zatrzymaj wszystkich konsumentów Ctrl+C.
Jeżeli commit nie powiedzie się podczas rebalance i konsument zakończy się komunikatem błędu,
uruchom go ponownie z tym samym group_id. Niezatwierdzony rekord może zostać przetworzony ponownie.

### C. Nowa grupa i replay zachowanej historii

Uruchom nową, niezależną grupę konsumentów (upewnij się, że jej identyfikator nie był wcześniej używany):

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-replay-1 --name REPLAY --delay 0 --count 6 --from earliest
```

Nowa grupa odczyta sześć historycznych rekordów, mimo że grupa analityczna zakończyła ich obsługę.
Każda grupa ma oddzielne zatwierdzone offsety. `earliest` działa przy braku poprawnego offsetu;
wznowienie starej grupy rozpoczyna od ostatnio zatwierdzonej pozycji.

Porównaj z RabbitMQ: po ACK klasyczna kolejka usuwa wiadomość. W Kafce commit pozycji
nie usuwa rekordu; replay jest możliwy w granicach historii zachowanej przez retencję.

Opcjonalnie, aby **świadomie cofnąć postęp istniejącej grupy** (wszyscy jej konsumenci muszą
być zatrzymani), najpierw podgląd, a dopiero potem wykonanie:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group grupa-replay-1 --topic temperatury --reset-offsets --to-earliest --dry-run
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --group grupa-replay-1 --topic temperatury --reset-offsets --to-earliest --execute
```

Powyższe polecenie zmienia pozycję istniejącej grupy, więc w aplikacji produkcyjnej
może spowodować ponowne efekty biznesowe.

### D. Awaria przed commitem i powtórny odczyt

W tym ćwiczeniu używamy osobnej, nowej grupy i ręcznie przypisanej partycji 0, aby
następne uruchomienie deterministycznie odczytało ten sam rekord. Zobacz, że partycja 0 zawiera
rekordy po scenariuszu A. Jeżeli jest pusta, wyślij:

```powershell
.\.venv\Scripts\python.exe producer.py --sensor sensor-01 --count 1
```

Teraz uruchom celowo awaryjnego konsumenta:

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-awaria-1 --name AWARIA --partition 0 --delay 1 --crash-before-commit
```

Proces sam zakończy się kodem 10 **po symulowanej pracy, ale przed commitem**. Zapisz
eventId, partycję i offset z konsoli. Uruchom zdrowego konsumenta z tą samą grupą:

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-awaria-1 --name C1 --partition 0 --delay 0 --count 1
```

Odczytany zostanie ten sam rekord (partycja, offset, eventId), a konsument zatwierdzi
offset+1. Kafka nie ma flagi redelivered analogicznej do RabbitMQ — identyfikujemy powtórkę
przez tożsamość rekordu i pozycję.

Ręczne przypisanie partycji (`--partition`) celowo omija automatyczny rebalance. Nie stosuj
go równolegle z grupą o tym samym ID korzystającą z automatycznego przydziału.

Wniosek: commit po wykonaniu zadania umożliwia przetwarzanie co najmniej raz.
Nie chroni przed podwojeniem efektu w razie awarii w oknie między wykonaniem a commitem.
W prawdziwym systemie efekt biznesowy powinien być idempotentny (np. unikalny eventId w bazie).

### E. Zatruta wiadomość i Dead Letter Topic

Uruchom ponownie zwykłego konsumenta z głównej grupy (przy braku zaległości):

```powershell
.\.venv\Scripts\python.exe consumer.py --group grupa-analityczna-1 --name C1 --delay 0
```

W drugim oknie wyślij jedną celowo niepoprawną wiadomość:

```powershell
.\.venv\Scripts\python.exe producer.py --poison
```

Konsument wykryje błąd JSON i zapisze kopię rekordu z metadanymi do `temperatury.DLT`.
Dopiero po potwierdzeniu publikacji do DLT zatwierdzi offset źródłowy.

W Kafbat UI otwórz temat `temperatury.DLT` → Messages (lub użyj CLI z pkt 4). Pokaż sourceTopic, sourcePartition,
sourceOffset, źródłowy klucz, przyczynę błędu i treść. DLT jest wzorcem aplikacyjnym;
Kafka nie przenosi uszkodzonej wiadomości do niego automatycznie.
Awaria po zapisie DLT, lecz przed commitem może spowodować duplikat w DLT.
W tym przykładzie celowo nie implementujemy transakcyjnego consume-transform-produce.

### F. Opcjonalnie: trwałość logu i offsetów po restarcie

Zatrzymaj skrypty przez Ctrl+C. Zrestartuj broker:

```powershell
docker compose restart kafka
docker compose up -d --wait kafka
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic temperatury
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group grupa-analityczna-1
```

W panelu (jeśli go uruchomiono) lub CLI powinny pozostać tematy, rekordy i zatwierdzone offsety. Dane brokera są w wolumenie
`kafka_data`. To test planowego restartu jednego brokera, **nie** test replikacji i HA:
partycje mają współczynnik replikacji 1.

## 3. Zakończenie

Zatrzymaj aktywne skrypty przez Ctrl+C:

```powershell
docker compose --profile ui down
```

Wolumen z danymi pozostanie. Aby świadomie zacząć demonstrację od pustego logu:

```powershell
docker compose --profile ui down -v
```

**Uwaga:** drugie polecenie trwale usuwa wolumen tej demonstracji, tematy, historię
i offsety konsumentów; przy ponownym uruchomieniu utwórz tematy zgodnie z pkt 1.

## 4. Diagnostyka i demonstracja bez panelu UI

Kafbat UI służy wyłącznie wizualizacji danych; broker, producent i konsumenci
nie potrzebują go do działania. Polecenia CLI działają w kontenerze brokera
przez listener wewnętrzny `kafka:29092`.

**Broker i tematy:**

```powershell
docker compose ps -a
docker compose logs --tail 80 kafka
docker compose exec -T kafka printenv KAFKA_ADVERTISED_LISTENERS
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic temperatury
Test-NetConnection 127.0.0.1 -Port 9092
```

**Podgląd rekordów i offsetów (scenariusze A, C i F):**

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic temperatury --from-beginning --max-messages 3 --timeout-ms 10000 --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

Polecenie odczyta do trzech zachowanych rekordów. Nie używa grupy analitycznej,
więc nie przesuwa jej zatwierdzonych offsetów. Jeżeli rekordów jest mniej,
po upływie limitu zakończy się komunikatem o timeout.

**Podgląd grup i lagu (scenariusze B–D i F):**

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group grupa-analityczna-1
```

**Podgląd DLT po scenariuszu E:**

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic temperatury.DLT --from-beginning --max-messages 1 --timeout-ms 10000 --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

Jeżeli w DLT są starsze błędne rekordy, polecenie pokaże najstarszy zachowany.
Sprawdź źródłową partycję i offset względem komunikatu konsumenta.
W razie potrzeby zwiększ --max-messages, aby obejrzeć kolejne rekordy.

**Panel UI:**

```powershell
docker compose --profile ui ps -a
docker compose --profile ui logs --tail 80 kafka-ui
```

- Gdy Docker Hub także odmawia pobrania obrazu, pomiń UI. Nie wyłączaj zabezpieczeń
  rejestru ani sieci. Scenariusze A–F pozostają dostępne z CLI.
- Gdy port 8080 jest zajęty: sprawdź `docker ps`; zmień port UI zgodnie z pkt 1.
- Gdy broker jest zdrowy, TCP działa, ale Python zgłasza KafkaTimeoutError:
  sprawdź reklamowany HOST według pkt 0a oraz BOOTSTRAP_SERVERS wg pkt 0b.
  Samo `docker compose restart kafka` nie zastosuje nowego Compose;
  użyj `docker compose up -d --wait kafka` w dotychczasowym projekcie.
- Gdy producent zgłasza brak tematu, wykonaj oba polecenia tworzące tematy z pkt 1.
- Brak odczytu w istniejącej grupie nie oznacza braku danych. Sprawdź zatwierdzony offset i lag.
- Gdy konsument ponownie odczytuje błędny rekord, upewnij się, że istnieje `temperatury.DLT`.
- Do Pythona instaluj `kafka-python`, nie pakiet o nazwie `kafka`.

## 5. Lista kontrolna przed wykładem

Wykonaj próbę na swoim komputerze. W razie powtarzania ćwiczeń wybierz nowe
identyfikatory grup i uwzględnij wcześniej zapisane rekordy.

| Test | Kryterium powodzenia |
| --- | --- |
| 0a – broker | Stan healthy, poprawna wartość HOST w konfiguracji, oba tematy |
| 0b – klient | Producent wypisuje CONFIRM z partycją i offsetem |
| UI (opcjonalny) | Panel pokazuje klaster, tematy i rekordy; w razie błędu użyj CLI |
| A | Rekordy zapisane bez konsumenta; stały klucz trafia do jednej partycji |
| B | Rozłączne przydziały partycji w grupie; spadek lagu po zakończeniu producenta |
| C | Nowa grupa odczytuje zachowaną historię |
| D | Kod zakończenia 10 po celowej awarii; ponowny odczyt tego samego eventId i offsetu |
| E | DLT zawiera źródłowe metadane, a offset jest zatwierdzany po zapisie DLT |
| F | Po planowym restarcie broker zachowuje tematy, rekordy i offsety |

Wersja v3 została sprawdzona statycznie. Wykonanie powyższych prób w rzeczywistym
Dockerze na komputerze prowadzącego jest potrzebne, aby potwierdzić działanie
wszystkich scenariuszy.

## Dokumentacja

- https://docs.docker.com/compose/how-tos/profiles/

- https://kafka.apache.org/43/getting-started/docker/
- https://kafka.apache.org/43/documentation/
- https://ui.docs.kafbat.io/overview/getting-started
- https://hub.docker.com/r/kafbat/kafka-ui/tags
- https://kafka-python.readthedocs.io/en/stable/apidoc/KafkaProducer.html
- https://kafka-python.readthedocs.io/en/stable/apidoc/KafkaConsumer.html
