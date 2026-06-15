import json
import os
import time
import uuid

import matplotlib.pyplot as plt
import pandas as pd
import psycopg2
import streamlit as st
from kafka import KafkaProducer

KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv("KAFKA_BROKERS", "kafka:9092"),
    "topic": os.getenv("KAFKA_TOPIC", "transactions"),
}


def load_file(uploaded_file_):
    try:
        return pd.read_csv(uploaded_file_)
    except Exception as e:
        st.error(f"Ошибка загрузки файла: {e!s}")
        return None


def send_to_kafka(df, topic, bootstrap_servers, delay):
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            security_protocol="PLAINTEXT",
        )
        df = df.reset_index(drop=True)
        df["transaction_id"] = [str(uuid.uuid4()) for _ in range(len(df))]

        progress_bar = st.progress(0)
        total_rows = len(df)
        for idx, row in df.iterrows():
            producer.send(
                topic,
                value={
                    "transaction_id": row["transaction_id"],
                    "data": row.drop("transaction_id").to_dict(),
                },
            )
            progress_bar.progress((idx + 1) / total_rows)
            if delay > 0:
                time.sleep(delay)
        producer.flush()
        return True
    except Exception as e:
        st.error(f"Ошибка отправки данных: {e!s}")
        return False


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "fraud_db"),
        user=os.getenv("POSTGRES_USER", "fraud_user"),
        password=os.getenv("POSTGRES_PASSWORD", "fraud_pass"),
    )


def load_fraud_transactions(limit=10):
    conn = get_db_connection()
    query = f"""
        SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, created_at
        FROM scores WHERE fraud_flag = 1
        ORDER BY created_at DESC LIMIT {limit}
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def load_scores(limit=100):
    conn = get_db_connection()
    query = f"""
        SELECT score FROM scores
        ORDER BY created_at DESC LIMIT {limit}
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}

st.title("Realtime Fraud Scoring — поток транзакций в Kafka")

uploaded_file = st.file_uploader("Загрузите CSV файл с транзакциями (формат test.csv)", type=["csv"])

if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
    st.session_state.uploaded_files[uploaded_file.name] = {
        "status": "Загружен",
        "df": load_file(uploaded_file),
    }
    st.success(f"Файл {uploaded_file.name} успешно загружен!")

if st.session_state.uploaded_files:
    st.subheader("Список загруженных файлов")
    n_rows = st.number_input("Сколько строк отправить (поток)", min_value=1, max_value=100000, value=200)
    delay = st.number_input("Задержка между сообщениями, сек", min_value=0.0, max_value=2.0, value=0.05, step=0.01)

    for file_name, file_data in st.session_state.uploaded_files.items():
        cols = st.columns([4, 2, 2])
        with cols[0]:
            st.markdown(f"**Файл:** `{file_name}`")
            st.markdown(f"**Статус:** `{file_data['status']}`")
        with cols[2]:
            if st.button(f"Отправить {file_name}", key=f"send_{file_name}"):
                if file_data["df"] is not None:
                    with st.spinner("Отправка потока в Kafka..."):
                        success = send_to_kafka(
                            file_data["df"].head(int(n_rows)),
                            KAFKA_CONFIG["topic"],
                            KAFKA_CONFIG["bootstrap_servers"],
                            float(delay),
                        )
                        if success:
                            st.session_state.uploaded_files[file_name]["status"] = "Отправлен"
                            st.success("Поток отправлен в Kafka")
                else:
                    st.error("Файл не содержит данных")

st.divider()
st.header("Результаты скоринга")

if st.button("Посмотреть результаты"):
    st.subheader("Последние 10 фродовых транзакций (fraud_flag == 1):")
    fraud_df = load_fraud_transactions(limit=10)
    if not fraud_df.empty:
        st.dataframe(fraud_df)
    else:
        st.write("Нет записей с fraud_flag == 1")

    st.subheader("Гистограмма распределения скоров последних 100 транзакций:")
    score_df = load_scores(limit=100)
    if not score_df.empty:
        fig, ax = plt.subplots()
        ax.hist(score_df["score"], bins=40, color="steelblue", edgecolor="black")
        ax.set_title("Распределение скоров")
        ax.set_xlabel("Score")
        ax.set_ylabel("Частота")
        ax.grid(ls=":")
        st.pyplot(fig)
    else:
        st.write("Нет записей в базе для построения гистограммы")
