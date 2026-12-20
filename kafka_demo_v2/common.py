"""Wspólna konfiguracja demonstracji Kafki."""
import os

from kafka import KafkaProducer

TOPIC = "temperatury"
DLT = "temperatury.DLT"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092").split(",")


def make_producer(client_id):
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id=client_id,
        acks="all",                  # potwierdzenie od ISR
        enable_idempotence=True,     # deduplikacja ponowień przez producenta
        max_block_ms=15_000,
        request_timeout_ms=15_000,
        delivery_timeout_ms=30_000,
    )
