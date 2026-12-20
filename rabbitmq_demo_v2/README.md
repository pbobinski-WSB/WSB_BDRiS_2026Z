# RabbitMQ – demonstracja do wykładu 4 BDRiS

Przykład zachowuje ten sam strumień pomiarów temperatury co pierwotna demonstracja. 
Pokazuje **klasyczną kolejkę zadań**, a nie RabbitMQ Streams ani klaster wysokiej dostępności.
Wersje: RabbitMQ 4.4.2 (oficjalny obraz management), Pika 1.4.4. Python 3.10+.

## 1. Uruchomienie (Windows PowerShell)

Rozpakuj ZIP do nowego katalogu. Zatrzymaj poprzednią demonstrację w jej katalogu
(`docker compose down`), jeśli nadal zajmuje porty 5672 i 15672. Nie usuwaj starych danych, jeśli ich potrzebujesz.

W katalogu nowej demonstracji, gdzie znajduje się docker-compose.yml:

```powershell
docker compose up -d --wait
docker compose ps
docker compose exec rabbitmq rabbitmq-diagnostics server_version

py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Otwórz panel zarządzania: http://localhost:15672
- Użytkownik: `demo`
- Hasło: `demo-local`

Porty są powiązane z 127.0.0.1; dane logowania są wyłącznie do lokalnego demo.
W razie potrzeby można nadpisać zmienne RABBITMQ_USER i RABBITMQ_PASSWORD (przed pierwszym uruchomieniem; obie strony muszą mieć te same dane). Zmiana zmiennych nie resetuje użytkowników zapisanych wcześniej w wolumenie.

## 2. Scenariusz do pokazania studentom (15–20 min)

Otwórz osobne okna PowerShell w tym samym katalogu. Używaj poleceń poniżej.
Po pierwszym uruchomieniu skryptu w panelu **Queues and Streams** pojawią się:
- `temperatury` — trwała kolejka zadań.
- `temperatury.dlq` — kolejka błędnych komunikatów.

W zakładce **Exchanges** zobacz `temperatury.events` (direct, routing key `odczyt`) oraz
`temperatury.dlx` (dead-letter exchange, routing key `odrzucone`).

### A. Kolejka buforuje zadania

Nie uruchamiaj jeszcze konsumenta.

```powershell
.\.venv\Scripts\python.exe producer.py --count 10 --interval 0.2
```

W panelu kolejki temperatury pokaż: **Ready = 10**, **Unacked = 0**, **Consumers = 0** (zakładając pustą kolejkę na początku). 
Komunikat CONFIRM oznacza potwierdzenie publikacji przez brokera, nie wykonania zadania przez konsumenta.

### B. Konsumenci współdzielą pracę

W pierwszym oknie uruchom:

```powershell
.\.venv\Scripts\python.exe consumer.py --name C1 --delay 2
```

W drugim oknie:

```powershell
.\.venv\Scripts\python.exe consumer.py --name C2 --delay 2
```

W trzecim oknie:

```powershell
.\.venv\Scripts\python.exe producer.py --count 20 --interval 0.2
```

Zwróć uwagę na:
- **Ready** — wiadomości czekające na dostarczenie.
- **Unacked** — dostarczone, ale jeszcze niepotwierdzone.
- **prefetch=1** — maksymalnie jedna niepotwierdzona dostawa na konsumenta w tym przykładzie.
- C1 i C2 przetwarzają różne wiadomości (competing consumers).
- Po ACK wiadomość znika z kolejki, więc nie da się jej odtworzyć jak w logu Kafki.
- Podział pracy nie musi być idealnie równomierny — zależy od tempa pracy konsumentów.

### C. Awaria konsumenta przed ACK — redelivery

Poczekaj, aż kolejka będzie pusta. Zatrzymaj C1 oraz C2 (Ctrl+C). Opublikuj jedno zadanie:

```powershell
.\.venv\Scripts\python.exe producer.py --count 1
.\.venv\Scripts\python.exe consumer.py --name AWARIA --delay 1 --crash-before-ack
```

Proces demonstracyjnie sam się zakończy kodem 10 **po symulacji pracy, ale przed ACK**.
Po wykryciu zamknięcia połączenia broker ponownie udostępni wiadomość.
Uruchom zdrowego konsumenta:

```powershell
.\.venv\Scripts\python.exe consumer.py --name C1 --delay 1
```

Powinien pokazać **ten sam eventId** i `redelivered=True`, następnie ACK.
To ilustruje ryzyko powtórnego efektu biznesowego przy dostarczaniu co najmniej raz.
Idempotencja w systemie docelowym (np. unikalny eventId w bazie) zapobiega podwójnej realizacji operacji.
W tym demo alert jest wyłącznie wypisywany w konsoli — nie implementujemy utrwalonej deduplikacji.

### D. Zatruta wiadomość i DLQ

Pozostaw sprawnego konsumenta. W osobnym oknie wyślij błędne dane:

```powershell
.\.venv\Scripts\python.exe producer.py --poison
```

Konsument odrzuci komunikat przez NACK z `requeue=False`. Sprawdź w panelu, że
w kolejce `temperatury.dlq` przybyła wiadomość (Ready). 
W zakładce **Get messages** można podejrzeć treść i nagłówek `x-death`.
Użyj trybu z ponownym umieszczeniem w kolejce, jeśli nie chcesz usuwać tej wiadomości.

### E. Opcjonalnie: trwałość kolejki i danych po restarcie

Zatrzymaj wszystkie skrypty konsumenckie. Wypuść trzy poprawne pomiary i zrestartuj broker:

```powershell
.\.venv\Scripts\python.exe producer.py --count 3
docker compose restart rabbitmq
docker compose up -d --wait
```

W panelu powinny pozostać trzy potwierdzone wiadomości. Wykorzystano trwałą kolejkę i persistent messages, a dane brokera znajdują się w wolumenie `rabbitmq_data`. 
To pokaz pojedynczego węzła po planowym restarcie — **nie** test odporności na utratę dysku/węzła.
Quorum queue wymaga klastra z replikami na odrębnych węzłach, aby pokazać tolerowanie awarii węzła.

## 3. Zakończenie

Zatrzymaj producenta i konsumentów przez Ctrl+C, a następnie:

```powershell
docker compose down
```

Wolumen z danymi pozostanie. Aby świadomie usunąć wszystkie dane tej demonstracji i zacząć od zera:

```powershell
docker compose down -v
```

**Uwaga:** drugie polecenie trwale usuwa wolumen tej demonstracji i wszystkie przechowywane komunikaty.

## 4. Rozwiązywanie problemów

- Gdy port jest zajęty: sprawdź `docker ps` i zatrzymaj poprzedni broker.
- Gdy broker jeszcze nie odpowiada: `docker compose logs rabbitmq`.
- Przy błędzie PRECONDITION_FAILED (różne parametry istniejącej kolejki): stara kolejka może nie mieć DLX lub mieć inny typ. Użyj świeżego wolumenu po zabezpieczeniu potrzebnych danych; nie kasuj bez zastanowienia.
- Jeżeli używasz innego użytkownika i hasła, ustaw te same zmienne środowiskowe przed uruchomieniem Compose i skryptów.

## Dokumentacja

- https://www.rabbitmq.com/docs/confirms
- https://www.rabbitmq.com/docs/dlx
- https://www.rabbitmq.com/docs/queues
- https://www.rabbitmq.com/docs/quorum-queues
- https://pika.readthedocs.io/en/stable/examples/blocking_delivery_confirmations.html
