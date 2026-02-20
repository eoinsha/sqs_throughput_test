#!/usr/bin/env python3
"""
SQS Throughput Benchmarking CLI

Benchmark SQS message sending performance using concurrent batch sends.
Uses asyncio with aiobotocore for optimal performance.
"""

import asyncio
import time
import uuid
import json
import random
from typing import List
import click
from aiobotocore.session import get_session


async def generate_messages(count: int) -> List[dict]:
    """Generate random test messages."""
    messages = []
    for i in range(count):
        messages.append({
            "id": str(uuid.uuid4()),
            "index": i,
            "data": {
                "value": random.randint(1, 1000000),
                "timestamp": time.time(),
                "text": f"test-message-{i}"
            }
        })
    return messages


async def send_batch(sqs_client, queue_url: str, messages: List[dict]) -> int:
    """Send a batch of messages (max 10 per SQS batch limit)."""
    if not messages:
        return 0

    batch_size = 10
    total_sent = 0

    for i in range(0, len(messages), batch_size):
        batch = messages[i:i + batch_size]
        entries = [
            {
                "Id": str(j),
                "MessageBody": json.dumps(msg)
            }
            for j, msg in enumerate(batch)
        ]

        try:
            response = await sqs_client.send_message_batch(
                QueueUrl=queue_url,
                Entries=entries
            )
            total_sent += len(response.get("Successful", []))
        except Exception as e:
            click.echo(f"Error sending batch: {e}", err=True)

    return total_sent


async def benchmark_sqs(
    queue_url: str,
    num_messages: int,
    concurrency: int,
) -> dict:
    """Benchmark SQS sending performance with concurrent batch sends"""
    session = get_session()

    click.echo(f"Starting SQS throughput benchmark...")
    click.echo(f"  Queue: {queue_url}")
    click.echo(f"  Messages: {num_messages:,}")
    click.echo(f"  Concurrent senders: {concurrency}")
    click.echo()

    click.echo("Generating messages...")
    all_messages = await generate_messages(num_messages)
    click.echo(f"Generated {len(all_messages):,} messages")
    click.echo()

    messages_per_sender = num_messages // concurrency
    message_batches = [
        all_messages[i * messages_per_sender:(i + 1) * messages_per_sender]
        for i in range(concurrency)
    ]
    # add remaining messages to the last sender
    if num_messages % concurrency:
        message_batches[-1].extend(all_messages[concurrency * messages_per_sender:])

    async with session.create_client("sqs") as sqs_client:
        click.echo("Starting concurrent sends...")
        start_time = time.time()

        tasks = [
            send_batch(sqs_client, queue_url, batch)
            for batch in message_batches
        ]
        results = await asyncio.gather(*tasks)

        elapsed = time.time() - start_time

    total_sent = sum(results)
    throughput = total_sent / elapsed if elapsed > 0 else 0

    click.echo()
    click.echo("=" * 60)
    click.echo("BENCHMARK RESULTS")
    click.echo("=" * 60)
    click.echo(f"Total messages sent: {total_sent:,}")
    click.echo(f"Total time: {elapsed:.2f}s")
    click.echo(f"Throughput: {throughput:,.0f} messages/sec")
    click.echo(f"Avg time per message: {(elapsed / total_sent) * 1000:.2f}ms")
    click.echo("=" * 60)

    return {
        "total_sent": total_sent,
        "elapsed_seconds": elapsed,
        "throughput_msgs_per_sec": throughput,
        "avg_time_per_msg_ms": (elapsed / total_sent) * 1000 if total_sent > 0 else 0
    }


@click.command()
@click.option(
    "--queue-url",
    required=True,
    help="SQS queue URL"
)
@click.option(
    "--messages",
    "-m",
    type=int,
    default=10000,
    help="Number of messages to send (default: 10k, max: 1m)"
)
@click.option(
    "--concurrency",
    "-c",
    type=int,
    default=50,
    help="Number of concurrent senders (default: 50)"
)
def main(queue_url: str, messages: int, concurrency: int):
    if messages > 1_000_000:
        click.echo("Error: Maximum 1,000,000 messages allowed", err=True)
        raise click.Exit(1)

    if concurrency < 1:
        click.echo("Error: Concurrency must be at least 1", err=True)
        raise click.Exit(1)

    asyncio.run(benchmark_sqs(queue_url, messages, concurrency))


if __name__ == "__main__":
    main()
