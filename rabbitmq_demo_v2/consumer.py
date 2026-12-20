"""Konsument: ACK po wykonaniu zadania, DLQ dla złych danych, symulacja awarii."""
import argparse
import json
import math
import os
import time

import pika

from common import QUEUE, connect, declare_topology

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


def make_callback(name, delay, crash_before_ack):
    def callback(ch, method, properties, body):
        prefix = f"[{name}]"
        try:
            reading = parse_reading(body)
        except (ValueError, UnicodeError, OverflowError) as exc:
            print(f"{prefix} NACK | {exc} | requeue=False → DLQ", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        print(
            f"{prefix} ODEBRANO | redelivered={method.redelivered} | "
            f"{reading['eventId']} | {reading['sensorId']} | "
            f"{reading['temperatura']}°C",
            flush=True,
        )

        # Symulujemy wykonanie zadania, np. ocenę pomiaru.
        time.sleep(delay)
        if reading["temperatura"] > ALERT_THRESHOLD:
            print(f"{prefix} ALERT: wysoka temperatura!", flush=True)

        if crash_before_ack:
            # Celowa awaria procesu bez ACK i bez graceful shutdown.
            # Broker zwolni niepotwierdzoną dostawę po zamknięciu połączenia.
            print(f"{prefix} AWARIA przed ACK! Proces zostanie zakończony.", flush=True)
            os._exit(10)

        ch.basic_ack(delivery_tag=method.delivery_tag)
        print(f"{prefix} ACK | {reading['eventId']}", flush=True)

    return callback


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="C1", help="Nazwa konsumenta.")
    parser.add_argument("--delay", type=float, default=0.5,
                        help="Symulowany czas pracy w sekundach (0–10).")
    parser.add_argument("--crash-before-ack", action="store_true",
                        help="Celowo zakończ proces przy pierwszej poprawnej wiadomości.")
    args = parser.parse_args()
    if not 0 <= args.delay <= 10:
        parser.error("--delay musi należeć do [0, 10].")

    connection = None
    try:
        connection = connect()
        channel = connection.channel()
        declare_topology(channel)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(
            queue=QUEUE,
            on_message_callback=make_callback(args.name, args.delay, args.crash_before_ack),
            auto_ack=False,
        )
        print(f"[{args.name}] Konsument gotowy, kolejka={QUEUE}. Ctrl+C kończy pracę.")
        channel.start_consuming()
        return 0
    except KeyboardInterrupt:
        print(f"\n[{args.name}] Zatrzymywanie konsumenta...")
        return 0
    except pika.exceptions.AMQPError as exc:
        print(f"BŁĄD AMQP: {exc}")
        return 1
    finally:
        if connection is not None and connection.is_open:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
