# SQS Throughput Benchmark CLI

A Python CLI for benchmarking Amazon SQS message sending performance using optimal concurrent batch send patterns.

## Overview

This tool measures the throughput of sending messages to AWS SQS using concurrent batch sends.
(the bottleneck for SQS is the client, not the service itself).

## Installation

Install dependencies with `uv`:

```bash
uv sync
```

## Usage

### Basic Usage

```bash
uv run main.py --queue-url <YOUR_QUEUE_URL>
```

### Examples

**Send 10,000 messages with 50 concurrent senders (default):**
```bash
uv run main.py --queue-url https://sqs.us-east-1.amazonaws.com/123456789012/my-queue
```

**Send 1 million messages with 100 concurrent senders:**
```bash
uv run main.py \
  --queue-url https://sqs.us-east-1.amazonaws.com/123456789012/my-queue \
  --messages 1000000 \
  --concurrency 100
```

### Options

- `--queue-url` (required): The full URL of your SQS queue
- `-m, --messages`: Number of messages to send (default: 10,000, max: 1,000,000)
- `-c, --concurrency`: Number of concurrent senders (default: 50)

## How It Works

1. **Message Generation**: Randomly generates test messages with UUID, index, timestamp, and data
2. **Message Distribution**: Divides messages evenly across concurrent senders
3. **Batch Sending**: Each sender batches messages in groups of 10 (SQS SendMessageBatch limit)
4. **Concurrent Execution**: All senders run concurrently using asyncio and aiobotocore
5. **Performance Measurement**: Tracks total time and calculates throughput (messages/sec)

## Sample Output

```
Starting SQS throughput benchmark...
  Queue: https://sqs.us-east-1.amazonaws.com/123456789012/my-queue
  Messages: 10,000
  Concurrent senders: 50

Generating messages...
Generated 10,000 messages

Starting concurrent sends...

============================================================
BENCHMARK RESULTS
============================================================
Total messages sent: 1,000,000
Total time: 272.25s
Throughput: 3,673 messages/sec
Avg time per message: 0.27ms
============================================================
```

## Requirements

- Python 3.12+
- aiobotocore
- boto3
- click
