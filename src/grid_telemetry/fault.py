"""Command line tool that creates a fault on simulated substations."""

import argparse
import asyncio
import json
import os

from aiokafka import AIOKafkaProducer

from grid_telemetry.substation import FAULTS

COMMANDS_TOPIC = "simulator-commands"


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fault", choices=FAULTS)
    parser.add_argument("site_ids", nargs="+", metavar="site_id", help="for example PS-0007")
    parser.add_argument("--seconds", type=int, default=30)
    args = parser.parse_args()

    producer = AIOKafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    )
    await producer.start()
    try:
        for site_id in args.site_ids:
            command = {"site_id": site_id, "fault": args.fault, "seconds": args.seconds}
            await producer.send(COMMANDS_TOPIC, json.dumps(command).encode())
        await producer.flush()
    finally:
        await producer.stop()
    print(f"{args.fault} on {len(args.site_ids)} substation(s) for {args.seconds}s")


if __name__ == "__main__":
    asyncio.run(main())
