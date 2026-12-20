"""Konsument: partycje, grupy, ręczny commit, powtórny odczyt i DLT."""
import argparse
import base64
import json
import math
import os
import time

from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from kafka.errors import KafkaError

from common import BOOTSTRAP_SERVERS, DLT, TOPIC, make_producer

ALERT_THRESHOLD = 30.0


def parse_reading(body):
    reading = json.loads(body)
    if not isinstance(reading, dict):
        raise ValueError("Oczekiwano obiektu JSON")
    for key in ("eventId", "sensorId"):
        if not isinstance(reading.get(key), str) or not reading[key]:
            raise ValueError(f"Brak poprawnego pola {key}")
    temp = reading.get("temperatura")
    if type(temp) not in (int, float) or not math.isfinite(temp):
        raise ValueError("Niepoprawna temperatura")
    if type(reading.get("timestamp")) is not int:
        raise ValueError("Niepoprawny timestamp")
    return reading


def commit_message(consumer, message):
    # Kafka przechowuje offset NASTĘPNEGO rekordu, nie ostatniego przetworzonego.
    partition = TopicPartition(message.topic, message.partition)
    consumer.commit({partition: OffsetAndMetadata(message.offset + 1, "")})


def publish_dead_letter(producer, message, error):
    identity = f"{message.topic}:{message.partition}:{message.offset}"
    envelope = {
        "sourceTopic": message.topic,
        "sourcePartition": message.partition,
        "sourceOffset": message.offset,
        "sourceKey": message.key.decode("utf-8", errors="replace") if message.key else None,
        "error": str(error),
        "body": message.value.decode("utf-8", errors="replace") if message.value else None,
        "bodyBase64": base64.b64encode(message.value).decode("ascii") if message.value is not None else None,
    }
    # DLT jest wzorcem aplikacyjnym. Najpierw potwierdzamy jego zapis.
    return producer.send(
        DLT, key=identity.encode("utf-8"),
        value=json.dumps(envelope).encode("utf-8"),
    ).get(timeout=35)


def process_message(consumer, message, args, dlt_producer):
    prefix = f"[{args.name}/{args.group}]"
    try:
        reading = parse_reading(message.value)
    except (ValueError, UnicodeError, OverflowError, TypeError) as exc:
        # Gdy publikacja DLT się nie powiedzie, nie zatwierdzamy offsetu.
        result = publish_dead_letter(dlt_producer, message, exc)
        print(f"{prefix} DLT | {message.topic}[{message.partition}] "
              f"offset={message.offset} -> {result.topic}[{result.partition}] "
              f"offset={result.offset}", flush=True)
        commit_message(consumer, message)
        print(f"{prefix} COMMIT | partition={message.partition} next={message.offset+1}",
              flush=True)
        return

    print(f"{prefix} ODEBRANO | partition={message.partition} offset={message.offset} | "
          f"eventId={reading['eventId']} | {reading['sensorId']} | "
          f"{reading['temperatura']}°C", flush=True)
    time.sleep(args.delay)
    if reading["temperatura"] > ALERT_THRESHOLD:
        print(f"{prefix} ALERT: wysoka temperatura!", flush=True)

    if args.crash_before_commit:
        print(f"{prefix} AWARIA przed COMMIT — proces kończy się kodem 10.", flush=True)
        os._exit(10)

    commit_message(consumer, message)
    print(f"{prefix} COMMIT | partition={message.partition} next={message.offset+1}",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", default="grupa-analityczna-1",
                        help="Identyfikator grupy konsumentów.")
    parser.add_argument("--name", default="C1", help="Nazwa klienta.")
    parser.add_argument("--delay", type=float, default=0.5,
                        help="Czas pracy nad rekordem (0–10 s).")
    parser.add_argument("--count", type=int, default=0,
                        help="Zakończ po N rekordach; 0 oznacza pracę do Ctrl+C.")
    parser.add_argument("--from", dest="offset_reset", choices=["earliest", "latest"],
                        default="earliest",
                        help="Początek odczytu tylko przy braku poprawnego zatwierdzonego offsetu.")
    parser.add_argument("--partition", type=int, default=None,
                        help="Ręczne przypisanie jednej partycji; tryb do izolowanego testu awarii.")
    parser.add_argument("--crash-before-commit", action="store_true",
                        help="Celowo przerwij proces po pierwszym poprawnym rekordzie, przed commitem.")
    args = parser.parse_args()
    if args.count < 0 or not 0 <= args.delay <= 10 or (
        args.partition is not None and args.partition < 0
    ):
        parser.error("Niepoprawna liczba rekordów, czas pracy lub numer partycji.")

    consumer = None
    dlt_producer = None
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            client_id=f"demo-{args.name}",
            group_id=args.group,
            enable_auto_commit=False,
            auto_offset_reset=args.offset_reset,
            max_poll_records=1,
            max_poll_interval_ms=300_000,
        )
        if args.partition is None:
            consumer.subscribe([TOPIC])
        else:
            consumer.assign([TopicPartition(TOPIC, args.partition)])

        dlt_producer = make_producer(f"demo-dlt-{args.name}")
        print(f"[{args.name}] grupa={args.group}, reset={args.offset_reset}. Ctrl+C kończy pracę.")
        assignment = None
        processed = 0
        while args.count == 0 or processed < args.count:
            batch = consumer.poll(timeout_ms=1000, max_records=1)
            current = consumer.assignment()
            if current != assignment:
                assignment = current
                print(f"[{args.name}] Przydział partycji: "
                      f"{sorted(tp.partition for tp in current)}", flush=True)
            for records in batch.values():
                for message in records:
                    process_message(consumer, message, args, dlt_producer)
                    processed += 1
        return 0
    except KeyboardInterrupt:
        print(f"\n[{args.name}] Zatrzymywanie konsumenta...")
        return 0
    except KafkaError as exc:
        print(f"BŁĄD KAFKI: {exc}. Niezatwierdzony rekord może zostać odczytany ponownie.")
        return 1
    finally:
        if consumer is not None:
            consumer.close(autocommit=False, timeout_ms=5000)
        if dlt_producer is not None:
            dlt_producer.close(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
