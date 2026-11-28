import json
import time
import socket
from datetime import datetime, timezone

import psutil
from kafka import KafkaProducer


KAFKA_SERVER = f"IP:9094"

SERVER_ID = socket.gethostname()


producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)


def collect_metrics():

    memory = psutil.virtual_memory()
    disk = psutil.disk_usage("/")
    network = psutil.net_io_counters()

    data = {
        "server_id": SERVER_ID,

        "timestamp":
            datetime.now(timezone.utc).isoformat(),

        "cpu_percent":
            psutil.cpu_percent(interval=1),

        "memory_percent":
            memory.percent,

        "disk_percent":
            disk.percent,

        "network_sent_mb":
            round(
                network.bytes_sent / (1024 * 1024),
                2
            ),

        "network_received_mb":
            round(
                network.bytes_recv / (1024 * 1024),
                2
            ),

        "process_count":
            len(psutil.pids())
    }

    return data


while True:

    metrics = collect_metrics()

    try:

        future = producer.send(
            "server-metrics",
            value=metrics
        )

        metadata = future.get(timeout=10)

        print(
            f"Sent → "
            f"topic={metadata.topic}, "
            f"partition={metadata.partition}, "
            f"offset={metadata.offset}"
        )

        print(metrics)

    except Exception as error:

        print("Kafka error:", error)

    time.sleep(10)