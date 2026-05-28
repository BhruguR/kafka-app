# kafka-app

A bare-bones Python + Apache Kafka news-categorisation pipeline. The categorization is done by BerT, this is an out of the box categorization, and currently the kafka producer is mocked, ideally I want to cosume the firehose of some news site. 

```
mock producer  →  Kafka (KRaft)  →  consumer  →  BERTopic categorizer
```

## Project layout

```
kafka-app/
├── docker-compose.yml       # Kafka broker (KRaft, no Zookeeper)
├── .env                     # Runtime config (copy of .env.example)
├── .env.example             # Template for environment variables
├── requirements.txt
├── producer/
│   └── mock_producer.py     # Generates fake news → Kafka topic
├── consumer/
│   └── consumer.py          # Reads from Kafka, batches, categorizes
└── categorizer/
    └── topic_model.py       # BERTopic wrapper
```

## Quick start

### 1. Start Kafka

```bash
docker compose up -d
```

Kafka will be available at `localhost:9092`.

### 2. Install Python dependencies

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS / Linux

pip install -r requirements.txt
```

### 3. Run the consumer (Terminal 1)

```bash
python -m consumer.consumer
```

The consumer waits for articles and prints categorization results once a
full batch arrives.

### 4. Run the mock producer (Terminal 2)

```bash
python -m producer.mock_producer
```

Fake news articles are published to Kafka every `PUBLISH_INTERVAL_SECONDS`
seconds.  Once `BATCH_SIZE` articles accumulate, the consumer prints a
grouped summary.

## Configuration

All settings live in `.env` (see `.env.example`):

| Variable                    | Default              | Description                              |
|-----------------------------|----------------------|------------------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS`   | `localhost:9092`     | Kafka broker address                     |
| `KAFKA_TOPIC`               | `news-raw`           | Topic name for raw articles              |
| `KAFKA_CONSUMER_GROUP`      | `news-categorizer`   | Consumer group ID                        |
| `PUBLISH_INTERVAL_SECONDS`  | `2`                  | Seconds between mock article publishes   |
| `BATCH_SIZE`                | `10`                 | Articles per BERTopic categorisation run |

## How categorisation works

[BERTopic](https://maartengr.github.io/BERTopic/) embeds each article
(headline + body) using a sentence-transformer model, clusters the
embeddings with HDBSCAN, then generates human-readable topic labels from
the top keywords in each cluster.  Articles that don't fit any cluster
are labelled **Uncategorized**.

## Next steps (planned)

- [ ] Swap mock producer for a real news API (e.g. NewsAPI.org, RSS feeds)
- [ ] Persist topic assignments to a database
- [ ] Add a dashboard / visualisation
- [ ] Fine-tune or replace BERTopic with a supervised classifier
