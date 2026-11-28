import json
import subprocess
import socket
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_SERVER = f"IP:9094"
TOPIC = "system-logs"

SERVER_ID = socket.gethostname()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def journal_timestamp(raw_timestamp):
    """Convert systemd journal microseconds to UTC ISO 8601."""
    try:
        timestamp_us = int(raw_timestamp)
        return datetime.fromtimestamp(
            timestamp_us / 1_000_000,
            tz=timezone.utc
        ).isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def classify_event(log):
    message = str(log.get("MESSAGE", "")).lower()
    process_name = str(log.get("_COMM", "")).lower()
    identifier = str(log.get("SYSLOG_IDENTIFIER", "")).lower()
    priority_raw = log.get("PRIORITY")

    try:
        priority = int(priority_raw)
    except (TypeError, ValueError):
        priority = None

    event_type = "system_event"
    severity = "INFO"
    detection_rule = "GENERAL_SYSTEM_EVENT"

    # SSH authentication failures
    if (
        "failed password" in message
        or "authentication failure" in message
        or "failed publickey" in message
    ):
        event_type = "authentication_failure"
        severity = "WARNING"
        detection_rule = "SSH_AUTH_FAILURE"

    # Successful SSH authentication
    elif (
        "accepted password" in message
        or "accepted publickey" in message
    ):
        event_type = "ssh_login_success"
        severity = "INFO"
        detection_rule = "SSH_LOGIN_SUCCESS"

    # Privileged command activity
    elif (
        process_name == "sudo"
        or identifier == "sudo"
        or "sudo:" in message
    ):
        event_type = "privileged_command"
        severity = "INFO"
        detection_rule = "SUDO_ACTIVITY"

    # Service failures
    elif any(
        phrase in message
        for phrase in (
            "failed to start",
            "failed with result",
            "main process exited",
            "dependency failed"
        )
    ):
        event_type = "service_failure"
        severity = "ERROR"
        detection_rule = "SERVICE_FAILURE"

    # Kernel out-of-memory events
    elif (
        "out of memory" in message
        or "oom-kill" in message
        or (
            "killed process" in message
            and "memory" in message
        )
    ):
        event_type = "resource_pressure"
        severity = "ERROR"
        detection_rule = "KERNEL_MEMORY_PRESSURE"

    # Map original systemd priority to a basic severity
    elif priority is not None:
        if priority <= 2:
            severity = "CRITICAL"
        elif priority == 3:
            severity = "ERROR"
        elif priority == 4:
            severity = "WARNING"
        elif priority in (5, 6):
            severity = "INFO"
        elif priority == 7:
            severity = "DEBUG"

    return {
        "event_type": event_type,
        "severity": severity,
        "detection_rule": detection_rule
    }


def process_log(line):
    try:
        log = json.loads(line)

        event_time = journal_timestamp(
            log.get("__REALTIME_TIMESTAMP")
        )

        if not event_time:
            # Do not silently substitute ingestion time for event time.
            return None

        priority_raw = log.get("PRIORITY")

        try:
            priority = (
                int(priority_raw)
                if priority_raw is not None
                else None
            )
        except (TypeError, ValueError):
            priority = None

        # Classify the journal event
        classification = classify_event(log)

        event = {
            # Existing fields
            "server_id": SERVER_ID,
            "timestamp": event_time,
            "hostname": log.get("_HOSTNAME"),
            "service": log.get("_SYSTEMD_UNIT"),
            "priority": priority,
            "message": log.get("MESSAGE"),
            "syslog_identifier": log.get("SYSLOG_IDENTIFIER"),
            "pid": log.get("_PID"),
            "transport": log.get("_TRANSPORT"),

            # Classification fields
            "event_type": classification["event_type"],
            "severity": classification["severity"],
            "detection_rule": classification["detection_rule"],

            # Additional collection and investigation fields
            "ingested_at": utc_now(),
            "source_type": "systemd_journal",
            "process_name": log.get("_COMM"),
            "executable": log.get("_EXE"),
            "command_line": log.get("_CMDLINE"),
            "uid": log.get("_UID"),
            "gid": log.get("_GID"),
            "audit_login_uid": log.get("_AUDIT_LOGINUID"),
            "audit_session": log.get("_AUDIT_SESSION"),
            "boot_id": log.get("_BOOT_ID"),
            "journal_cursor": log.get("__CURSOR"),
            "systemd_invocation_id": log.get(
                "_SYSTEMD_INVOCATION_ID"
            ),
            "selinux_context": log.get("_SELINUX_CONTEXT"),

            # Preserve the original journal record
            "raw": log
        }

        return event

    except (json.JSONDecodeError, TypeError):
        return None


print("Starting improved Linux log producer...")
print(f"Kafka: {KAFKA_SERVER}")
print(f"Topic: {TOPIC}")
print(f"Server: {SERVER_ID}")


command = [
    "journalctl",
    "-f",
    "-n", "0",
    "-o", "json",
    "--no-pager"
]

producer = None
process = None

try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1
    )

    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1
    )

    for line in process.stdout:
        line = line.strip()

        if not line:
            continue

        event = process_log(line)

        if event is None:
            print("Skipped an invalid or timestamp-less journal record.")
            continue

        try:
            metadata = producer.send(
                TOPIC,
                value=event
            ).get(timeout=10)

            print(
                f"Sent event | topic={metadata.topic} "
                f"partition={metadata.partition} "
                f"offset={metadata.offset} "
                f"service={event['service']} "
                f"priority={event['priority']} "
                f"type={event['event_type']} "
                f"severity={event['severity']}"
            )

        except Exception as error:
            print("Kafka publishing error:", error)
            time.sleep(2)

except KeyboardInterrupt:
    print("\nStopping log producer...")

except Exception as error:
    print("Log producer error:", error)

finally:
    if process is not None:
        process.terminate()
        process.wait(timeout=5)

    if producer is not None:
        producer.flush()
        producer.close()

    print("Log producer stopped.")