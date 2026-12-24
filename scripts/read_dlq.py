r"""Print the messages in the dead-letter topic.

Reads from the beginning without a consumer group, so it never commits offsets or
affects any worker. Run from the host with the project's venv (needs aiokafka):

    .\.venv\Scripts\python scripts\read_dlq.py
    .\.venv\Scripts\python scripts\read_dlq.py --follow      # keep waiting for more
    .\.venv\Scripts\python scripts\read_dlq.py --bootstrap localhost:19092 --topic my-dlq

Defaults come from KAFKA_BOOTSTRAP_SERVERS / KAFKA_DLQ_TOPIC, else localhost:19092 and
payment-events-dlq.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import ConsumerRecord

# Shown first, in this order (see infrastructure/messaging/kafka_dead_letter.py).
KNOWN_HEADERS = (
    "error_type",
    "error_message",
    "attempts",
    "event_id",
    "original_topic",
    "original_partition",
    "original_offset",
    "failed_at",
)


def _payload(value: bytes | None) -> str:
    if value is None:
        return "(no value)"
    try:
        return json.dumps(json.loads(value), indent=2, ensure_ascii=False)
    except ValueError:
        return f"(not JSON) {value!r}"


def _print(record: ConsumerRecord[bytes, bytes]) -> None:
    headers = {key: raw.decode("utf-8", errors="replace") for key, raw in record.headers}
    key = record.key.decode("utf-8", errors="replace") if record.key else "(none)"
    print(f"--- {record.topic}/{record.partition}@{record.offset}  key={key}")
    for name in KNOWN_HEADERS:
        if name in headers:
            print(f"  {name:<19}{headers.pop(name)}")
    for name, value in headers.items():
        print(f"  {name:<19}{value}")
    print("  payload:")
    for line in _payload(record.value).splitlines():
        print(f"    {line}")


async def _partitions(bootstrap: str, topic: str) -> list[int]:
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        # list_topics first: describing a missing topic would AUTO-CREATE it on a
        # broker with auto-creation enabled (as in dev mode).
        if topic not in await admin.list_topics():
            return []
        [description] = await admin.describe_topics([topic])
    finally:
        await admin.close()
    return sorted(p["partition"] for p in description["partitions"])


async def read(bootstrap: str, topic: str, follow: bool) -> int:
    partitions = await _partitions(bootstrap, topic)
    if not partitions:
        print(f"topic {topic!r} does not exist (yet)", file=sys.stderr)
        return 0
    consumer: AIOKafkaConsumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, enable_auto_commit=False
    )
    await consumer.start()
    count = 0
    try:
        tps = [TopicPartition(topic, p) for p in partitions]
        consumer.assign(tps)
        await consumer.seek_to_beginning(*tps)
        end = await consumer.end_offsets(tps)

        async def caught_up() -> bool:
            positions = [await consumer.position(tp) for tp in tps]
            return all(pos >= end[tp] for pos, tp in zip(positions, tps, strict=True))

        while follow or not await caught_up():
            batches = await consumer.getmany(*tps, timeout_ms=1000)
            for records in batches.values():
                for record in records:
                    _print(record)
                    count += 1
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await consumer.stop()
    print(f"{count} dead letter(s) in {topic}")
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    )
    parser.add_argument("--topic", default=os.environ.get("KAFKA_DLQ_TOPIC", "payment-events-dlq"))
    parser.add_argument("--follow", action="store_true", help="keep waiting for new messages")
    args = parser.parse_args()
    asyncio.run(read(args.bootstrap, args.topic, args.follow))


if __name__ == "__main__":
    main()
