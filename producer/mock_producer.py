"""
mock_producer.py

Generates fake news articles and publishes them to the Kafka topic
defined by KAFKA_TOPIC in .env.

Run:
    python -m producer.mock_producer
"""

import json
import os
import random
import time
import uuid

from dotenv import load_dotenv
from faker import Faker
from kafka import KafkaProducer

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "news-raw")
PUBLISH_INTERVAL = float(os.getenv("PUBLISH_INTERVAL_SECONDS", "2"))

fake = Faker()

# ---------------------------------------------------------------------------
# Fake article templates — gives the mock data some variety so BERTopic
# has something meaningful to cluster later.
# ---------------------------------------------------------------------------
TEMPLATES = [
    # Politics
    "{name} won the {country} election with {pct}% of the vote, defeating {opponent}.",
    "Parliament passes new {adj} legislation on {topic} amid fierce debate.",
    "{country} president signs executive order targeting {topic}.",
    # Technology
    "{company} releases {product}, promising {pct}% faster performance.",
    "Researchers at {university} develop a breakthrough in {tech_field}.",
    "New AI model from {company} outperforms humans on {task} benchmark.",
    # Sports
    "{team} defeats {rival} {score}-{score2} in the {championship}.",
    "{player} breaks the world record in {sport} at the {tournament}.",
    "{country} wins gold in {sport} at the international games.",
    # Business / Finance
    "{company} stock surges {pct}% after announcing {product} deal.",
    "{company} reports Q{quarter} earnings above analyst expectations.",
    "Merger between {company} and {company2} valued at ${amount} billion.",
    # Health / Science
    "Scientists discover new treatment for {disease} using {method}.",
    "WHO warns of rising {disease} cases across {region}.",
    "Study links {habit} to {pct}% reduction in {disease} risk.",
    # Environment
    "{country} pledges to cut carbon emissions by {pct}% by {year}.",
    "Record {weather} event devastates {region}, leaving thousands displaced.",
    "New renewable energy project in {region} to power {amount} homes.",
]


def _fill(template: str) -> str:
    """Replace placeholder tokens with randomised fake values."""
    replacements = {
        "{name}": fake.name(),
        "{country}": fake.country(),
        "{pct}": str(random.randint(10, 95)),
        "{opponent}": fake.name(),
        "{adj}": random.choice(["comprehensive", "controversial", "landmark", "sweeping"]),
        "{topic}": random.choice(["healthcare", "immigration", "taxation", "education", "climate"]),
        "{company}": fake.company(),
        "{company2}": fake.company(),
        "{product}": fake.bs().title(),
        "{university}": f"University of {fake.city()}",
        "{tech_field}": random.choice(["quantum computing", "genomics", "battery technology", "NLP"]),
        "{task}": random.choice(["reasoning", "coding", "math", "multimodal"]),
        "{team}": f"{fake.city()} {random.choice(['FC', 'United', 'Rangers', 'City'])}",
        "{rival}": f"{fake.city()} {random.choice(['FC', 'United', 'Rangers', 'City'])}",
        "{score}": str(random.randint(0, 5)),
        "{score2}": str(random.randint(0, 5)),
        "{championship}": random.choice(["Champions League", "World Cup", "Super Bowl", "NBA Finals"]),
        "{player}": fake.name(),
        "{sport}": random.choice(["100m sprint", "swimming", "weightlifting", "marathon"]),
        "{tournament}": random.choice(["World Athletics", "Olympic Games", "Commonwealth Games"]),
        "{quarter}": str(random.randint(1, 4)),
        "{amount}": str(random.randint(1, 500)),
        "{disease}": random.choice(["diabetes", "influenza", "cancer", "COVID-19", "malaria"]),
        "{method}": random.choice(["gene editing", "mRNA therapy", "nanotechnology", "AI diagnostics"]),
        "{region}": fake.city(),
        "{habit}": random.choice(["daily exercise", "Mediterranean diet", "intermittent fasting"]),
        "{weather}": random.choice(["flooding", "wildfire", "heatwave", "drought", "hurricane"]),
        "{year}": str(random.randint(2030, 2050)),
    }
    result = template
    for token, value in replacements.items():
        result = result.replace(token, value)
    return result


def generate_article() -> dict:
    template = random.choice(TEMPLATES)
    headline = _fill(template)
    return {
        "id": str(uuid.uuid4()),
        "headline": headline,
        "body": " ".join(fake.sentences(nb=random.randint(3, 8))),
        "source": fake.domain_name(),
        "published_at": fake.iso8601(),
    }


def _print_article(article: dict) -> None:
    """Print a single article in a clean, readable format."""
    width = 72
    print()
    print("┌" + "─" * width + "┐")
    print(f"│  📰  {article['headline'][:width - 6]:<{width - 6}}│")
    print("├" + "─" * width + "┤")

    # Body — wrap at (width - 4) chars
    body = article.get("body", "")
    line_width = width - 4
    words = body.split()
    lines: list[str] = []
    current = ""
    for word in words:
        if len(current) + len(word) + 1 <= line_width:
            current = (current + " " + word).lstrip()
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)

    for line in lines:
        print(f"│  {line:<{width - 4}}│")

    print("├" + "─" * width + "┤")
    print(f"│  🔗  {article['source']:<30}  🕒  {article['published_at']:<{width - 42}}│")
    print(f"│  🆔  {article['id']:<{width - 6}}│")
    print("└" + "─" * width + "┘")


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"[producer] Connected to {KAFKA_BOOTSTRAP}. Publishing to '{KAFKA_TOPIC}' every {PUBLISH_INTERVAL}s.")
    print("[producer] Press Ctrl+C to stop.\n")

    try:
        while True:
            article = generate_article()
            producer.send(KAFKA_TOPIC, value=article)
            _print_article(article)
            time.sleep(PUBLISH_INTERVAL)
    except KeyboardInterrupt:
        print("\n[producer] Stopping.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
