# Card Transactions Lakehouse

A data engineering portfolio demo that processes synthetic card purchases and refunds with PySpark Structured Streaming and Delta Lake. It supports a reproducible file demo and a Kafka source for the same event format.

| Layer | Grain | Purpose |
|---|---|---|
| Bronze | One row per delivered payload | Preserve deliveries for traceability, including retries. |
| Silver | One row per accepted event ID | Validate required fields and merge new events by ID. |
| Quarantine | One row per invalid delivery | Preserve the payload and its first validation failure. |
| Gold | One row per UTC date, merchant, and currency | Report purchase counts, refund counts, gross sales, refunds, and net sales. |

A purchase and its refund share a `transaction_id` and have distinct `event_id` values. A retry reuses the same event ID. The Silver merge suppresses retries across micro-batches. Amounts are stored as integer cents, and metrics are grouped by currency before summing.

## Run locally

Use Python 3.11 and Java 17. The first run downloads Spark's Delta dependencies from Maven Central. The Kafka mode also downloads Spark's Kafka connector.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python pipeline.py --files samples --output run/files
python -m unittest discover -s tests -v
```

On Windows PowerShell, activate the environment with `.venv\Scripts\Activate.ps1`.

The five sample deliveries produce three Silver events and one quarantined payload. Gold contains one row.

| Date (UTC) | Merchant | Currency | Purchases | Refunds | Gross | Refunded | Net |
|---|---|---|---:|---:|---:|---:|---:|
| 2026-01-15 | m1 | USD | 2 | 1 | $20.50 | $2.50 | $18.00 |

![Gross sales $20.50, refunds $2.50, net sales $18.00](docs/sample-card-sales.png)

Chart calculated from the synthetic event fixture and checked against the expected Gold row above.

## Read from Kafka

With a reachable Kafka broker and a topic named `card-events`, publish each line of `samples/events.jsonl` as a separate message value. Then run:

```bash
python pipeline.py --brokers localhost:9092 --topic card-events --output run/kafka
```

Each invocation uses Spark's AvailableNow trigger to drain currently available data and stop. Run again with the same output directory and source to resume from the checkpoints. Use a fresh output directory when changing the input source. Gold is refreshed from the full Silver snapshot after each run. Run one writer per output directory and retain its checkpoints alongside the tables.

This demo assumes an event ID identifies an immutable event. When conflicting versions appear in the same micro-batch, the earliest timestamp and then lexical payload order determine the winner. Across batches the first accepted version wins. Refunds contribute to the day on which they occur.
