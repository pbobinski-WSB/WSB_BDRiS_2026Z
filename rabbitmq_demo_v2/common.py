"""Wspólna konfiguracja połączenia i topologii demonstracji."""
import os

import pika

QUEUE = "temperatury"
EXCHANGE = "temperatury.events"
ROUTING_KEY = "odczyt"
DLX = "temperatury.dlx"
DLQ = "temperatury.dlq"
DEAD_ROUTING_KEY = "odrzucone"


def connect():
    """Połączenie z brokerem wystawionym przez Docker Compose."""
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "demo"),
        os.getenv("RABBITMQ_PASSWORD", "demo-local"),
    )
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=os.getenv("RABBITMQ_HOST", "127.0.0.1"),
            port=int(os.getenv("RABBITMQ_PORT", "5672")),
            credentials=credentials,
            connection_attempts=10,
            retry_delay=2,
            heartbeat=60,
            blocked_connection_timeout=30,
        )
    )


def declare_topology(channel):
    """Trwały exchange i klasyczna kolejka z obsługą odrzuconych rekordów."""
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=DLX, exchange_type="direct", durable=True)
    channel.queue_declare(
        queue=DLQ, durable=True, arguments={"x-queue-type": "classic"}
    )
    channel.queue_bind(queue=DLQ, exchange=DLX, routing_key=DEAD_ROUTING_KEY)

    channel.queue_declare(
        queue=QUEUE,
        durable=True,
        arguments={
            "x-queue-type": "classic",
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": DEAD_ROUTING_KEY,
        },
    )
    channel.queue_bind(queue=QUEUE, exchange=EXCHANGE, routing_key=ROUTING_KEY)
