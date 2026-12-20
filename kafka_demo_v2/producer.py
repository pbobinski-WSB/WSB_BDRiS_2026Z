"""Producent pomiarów temperatury z kluczem sensorId i potwierdzaniem publikacji."""
import argparse
import json
import random
import time
from uuid import uuid4

from kafka.errors import KafkaError

from common import TOPIC, make_producer


def make_reading(sensor_id):
    return {
        "eventId": str(uuid4()),
        "sensorId": sensor_id,
        "temperatura": round(random.uniform(20, 32) + random.randint(0, 2), 2),
        "timestamp": int(time.time() * 1000),
    }


def publish(producer, reading, poison=False):
    key = reading["sensorId"].encode("utf-8")
    value = b"{niepoprawny-json" if poison else json.dumps(reading).encode("utf-8")

    # .get() oczekuje na odpowiedź brokera; dopiero wtedy znamy partycję i offset.
    result = producer.send(
        TOPIC,
        key=key,
        value=value,
        headers=[("eventId", reading["eventId"].encode("utf-8"))],
    ).get(timeout=35)
    print(
        f"CONFIRM | {result.topic}[{result.partition}] offset={result.offset} | "
        f"key={reading['sensorId']} | "
        f"{'BŁĘDNY JSON' if poison else reading}",
        flush=True,
    )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=0,
                        help="Liczba rekordów; 0 oznacza pracę do Ctrl+C.")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="Odstęp między publikacjami w sekundach.")
    parser.add_argument("--sensor", help="Stały klucz, np. sensor-01.")
    parser.add_argument("--poison", action="store_true",
                        help="Wyślij jedną celowo niepoprawną wiadomość i zakończ.")
    args = parser.parse_args()
    if args.count < 0 or not 0 <= args.interval <= 300:
        parser.error("--count musi być >= 0, --interval musi należeć do [0, 300].")

    producer = None
    try:
        producer = make_producer("demo-producent")
        print(f"Producent gotowy, topic={TOPIC}. Ctrl+C kończy pracę.")
        sent = 0
        while args.count == 0 or sent < args.count:
            # 9 kluczy w cyklu; domyślny partycjoner rozdziela je na partycje.
            sensor = args.sensor or f"sensor-{sent % 9 + 1:02d}"
            publish(producer, make_reading(sensor), args.poison)
            sent += 1
            if args.poison or (args.count and sent >= args.count):
                break
            time.sleep(args.interval)
        return 0
    except KeyboardInterrupt:
        print("\nZatrzymywanie producenta...")
        return 0
    except KafkaError as exc:
        print(f"BŁĄD KAFKI: {exc}. Sprawdź broker i jawne utworzenie tematu.")
        return 1
    finally:
        if producer is not None:
            producer.close(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
