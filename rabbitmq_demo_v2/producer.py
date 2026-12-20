"""Publikuje odczyty czujników z potwierdzeniem przyjęcia przez RabbitMQ."""
import argparse
import json
import random
import time
from uuid import uuid4

import pika

from common import EXCHANGE, ROUTING_KEY, connect, declare_topology


def make_reading():
    return {
        "eventId": str(uuid4()),
        "sensorId": f"sensor-0{random.randint(1, 3)}",
        "temperatura": round(random.uniform(20, 32) + random.randint(0, 2), 2),
        "timestamp": int(time.time() * 1000),
    }


def publish(channel, reading, poison=False):
    # W trybie --poison dane są celowo niepoprawne.
    body = b"{niepoprawny-json" if poison else json.dumps(reading).encode("utf-8")
    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=ROUTING_KEY,
        body=body,
        mandatory=True,
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,  # persistent
            message_id=reading["eventId"],
            timestamp=reading["timestamp"] // 1000,
        ),
    )
    # Po wywołaniu bez wyjątku broker potwierdził przyjęcie/routing.
    print(f"CONFIRM | {'BŁĘDNY JSON' if poison else reading}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=0,
                        help="Liczba odczytów; 0 oznacza pracę do Ctrl+C.")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="Odstęp między publikacjami w sekundach.")
    parser.add_argument("--poison", action="store_true",
                        help="Wyślij jedną celowo błędną wiadomość i zakończ.")
    args = parser.parse_args()
    if args.count < 0 or not 0 <= args.interval <= 300:
        parser.error("--count musi być >= 0, --interval musi należeć do [0, 300].")

    connection = None
    try:
        connection = connect()
        channel = connection.channel()
        declare_topology(channel)
        channel.confirm_delivery()  # publisher confirms
        print("Producent uruchomiony. Ctrl+C kończy pracę.", flush=True)

        sent = 0
        while args.count == 0 or sent < args.count:
            publish(channel, make_reading(), args.poison)
            sent += 1
            if args.poison or (args.count and sent >= args.count):
                break
            connection.sleep(args.interval)
        return 0
    except KeyboardInterrupt:
        print("\nZatrzymywanie producenta...")
        return 0
    except pika.exceptions.UnroutableError:
        print("BŁĄD: wiadomość nie została skierowana do kolejki.")
        return 1
    except pika.exceptions.NackError:
        print("BŁĄD: broker odrzucił publikację (publisher NACK).")
        return 1
    except pika.exceptions.AMQPError as exc:
        print(f"BŁĄD AMQP: {exc}")
        return 1
    finally:
        if connection is not None and connection.is_open:
            connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
