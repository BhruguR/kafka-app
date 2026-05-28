"""
consumer.py

Reads raw news articles from Kafka, batches them, and runs BERTopic
to assign each article a topic label.

Run:
    python -m consumer.consumer
"""

import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer

from categorizer.topic_model import NewsTopicModel

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-raw")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "news-categorizer")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))


def main() -> None:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    model = NewsTopicModel()

    print(f"[consumer] Listening on '{KAFKA_TOPIC}' (group={CONSUMER_GROUP}).")
    print(f"[consumer] Will categorize articles in batches of {BATCH_SIZE}.\n")
    print("[consumer] Press Ctrl+C to stop.\n")

    batch: list[dict] = []

    try:
        for message in consumer:
            article = message.value
            batch.append(article)
            print(f"[consumer] Received: {article.get('headline', '')[:80]}")

            if len(batch) >= BATCH_SIZE:
                _process_batch(batch, model)
                batch.clear()

    except KeyboardInterrupt:
        print("\n[consumer] Stopping.")
        if batch:
            print(f"[consumer] Processing remaining {len(batch)} article(s)...")
            _process_batch(batch, model)
    finally:
        consumer.close()


def _process_batch(batch: list[dict], model: "NewsTopicModel") -> None:
    """Categorize a batch and print the results."""
    texts = [a.get("headline", "") + " " + a.get("body", "") for a in batch]
    labels = model.categorize(texts)

    print("\n" + "=" * 60)
    print(f"  BATCH RESULTS ({len(batch)} articles)")
    print("=" * 60)
    for article, label in zip(batch, labels):
        headline = article.get("headline", "")[:70]
        print(f"  [{label:>20}]  {headline}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    main()
