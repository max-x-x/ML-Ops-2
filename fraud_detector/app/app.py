import json
import logging
import os
import sys

import pandas as pd
from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Gauge, Histogram, Summary, start_http_server

sys.path.append(os.path.abspath("./src"))
from preprocessing import load_artifacts, run_preproc
from scorer import load_model, make_pred

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("/app/logs/service.log"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")
MODEL_PATH = os.getenv("MODEL_PATH", "./models/my_catboost.cbm")
ARTIFACTS_PATH = os.getenv("ARTIFACTS_PATH", "./models/preproc_artifacts.pkl")

PROCESSING_TIME = Summary("transaction_processing_seconds", "Время обработки транзакции")
TRANSACTION_COUNT = Counter("transactions_total", "Общее количество обработанных транзакций")
FRAUD_SCORE = Histogram(
    "fraud_score",
    "Распределение скоров мошенничества",
    buckets=[i / 50.0 for i in range(51)],
)
FRAUD_RATIO = Gauge("fraud_ratio", "Доля мошеннических транзакций")


class ProcessingService:
    def __init__(self):
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "fraud-detector",
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.subscribe([TRANSACTIONS_TOPIC])
        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

        self.artifacts = load_artifacts(ARTIFACTS_PATH)
        self.model = load_model(MODEL_PATH)

        self.total_transactions = 0
        self.fraud_transactions = 0

        start_http_server(8000)
        logger.info("Prometheus метрики доступны на порту 8000")

    @PROCESSING_TIME.time()
    def process_message(self, msg):
        data = json.loads(msg.value().decode("utf-8"))
        transaction_id = data["transaction_id"]
        raw = data["data"]
        input_df = pd.DataFrame([raw])

        processed_df = run_preproc(input_df, self.artifacts)
        score, fraud_flag = make_pred(self.model, processed_df)

        TRANSACTION_COUNT.inc()
        FRAUD_SCORE.observe(score)
        self.total_transactions += 1
        if fraud_flag == 1:
            self.fraud_transactions += 1
        FRAUD_RATIO.set(self.fraud_transactions / self.total_transactions)

        result = {
            "transaction_id": transaction_id,
            "score": score,
            "fraud_flag": fraud_flag,
            "us_state": raw.get("us_state"),
            "merch": raw.get("merch"),
            "cat_id": raw.get("cat_id"),
            "amount": raw.get("amount"),
        }
        self.producer.produce(SCORING_TOPIC, value=json.dumps([result]))
        self.producer.flush()
        logger.info("Scored %s -> score=%.4f fraud=%d", transaction_id, score, fraud_flag)

    def run(self):
        while True:
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue
            try:
                self.process_message(msg)
            except Exception as e:
                logger.exception("Error processing message: %s", e)


if __name__ == "__main__":
    logger.info("Starting Kafka ML scoring service...")
    service = ProcessingService()
    try:
        service.run()
    except KeyboardInterrupt:
        logger.info("Service stopped by user")
