import json
import logging
import os

import psycopg2
from confluent_kafka import Consumer
from prometheus_client import Counter, Histogram, Summary, start_http_server

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB_WRITE_TIME = Summary("scoring_db_write_seconds", "Время записи скоринга в БД")
SCORING_COUNT = Counter("scorings_total", "Общее количество записанных скорингов")
FRAUD_SCORE_HISTOGRAM = Histogram(
    "scoring_fraud_score",
    "Распределение записанных скоров мошенничества",
    buckets=[i / 50.0 for i in range(51)],
)
FRAUD_COUNT = Counter("fraud_detected_total", "Количество обнаруженных мошеннических транзакций")

REQUIRED_KEYS = ["transaction_id", "score", "fraud_flag"]


def get_db_config():
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "database": os.getenv("POSTGRES_DB", "fraud_db"),
        "user": os.getenv("POSTGRES_USER", "fraud_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "fraud_pass"),
    }


def create_table(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scores (
                id SERIAL PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                score FLOAT NOT NULL,
                fraud_flag INT NOT NULL,
                us_state TEXT,
                merch TEXT,
                cat_id TEXT,
                amount FLOAT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        conn.commit()
        logger.info("Таблица 'scores' проверена или создана.")


@DB_WRITE_TIME.time()
def insert_score(conn, data):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO scores (transaction_id, score, fraud_flag, us_state, merch, cat_id, amount)
            VALUES (%s, %s, %s, %s, %s, %s, %s);
            """,
            (
                data["transaction_id"],
                data["score"],
                data["fraud_flag"],
                data.get("us_state"),
                data.get("merch"),
                data.get("cat_id"),
                data.get("amount"),
            ),
        )
        conn.commit()

    SCORING_COUNT.inc()
    FRAUD_SCORE_HISTOGRAM.observe(data["score"])
    if data["fraud_flag"] == 1:
        FRAUD_COUNT.inc()


def run_consumer():
    start_http_server(8001)
    logger.info("Prometheus метрики доступны на порту 8001")

    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    scoring_topic = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

    consumer = Consumer(
        {
            "bootstrap.servers": kafka_bootstrap_servers,
            "group.id": "scoring-writer",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([scoring_topic])
    logger.info("Подключение к Kafka: %s, топик: %s", kafka_bootstrap_servers, scoring_topic)

    conn = psycopg2.connect(**get_db_config())
    create_table(conn)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue
            try:
                data_list = json.loads(msg.value().decode("utf-8"))
                if not isinstance(data_list, list):
                    data_list = [data_list]
                for data in data_list:
                    if not all(k in data for k in REQUIRED_KEYS):
                        logger.error("Некорректный формат элемента: %s", data)
                        continue
                    insert_score(conn, data)
                    logger.info("Записано в БД: %s", data["transaction_id"])
            except Exception as e:
                logger.exception("Ошибка обработки сообщения: %s", e)
    except KeyboardInterrupt:
        logger.info("Потребитель остановлен пользователем.")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    logger.info("Запуск потребителя и писателя в БД...")
    run_consumer()
