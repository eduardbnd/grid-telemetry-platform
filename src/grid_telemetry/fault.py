"""Command line tool that creates a fault on a simulated substation."""

import argparse
import asyncio
import json
import os

from aiokafka import AIOKafkaProducer

from grid_telemetry.substation import FAULTS

COMMANDS_TOPIC = "simulator-commands"


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("site_id", help="for example PS-0007")
    parser.add_argument("fault", choices=FAULTS)
    parser.add_argument("--seconds", type=int, default=30)
    args = parser.parse_args()

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    )
    await producer.start()
    try:
        await producer.send_and_wait(COMMANDS_TOPIC, json.dumps(vars(args)).encode())
    finally:
        await producer.stop()
    print(f"{args.site_id}: {args.fault} for {args.seconds}s")


if __name__ == "__main__":
    asyncio.run(main())
