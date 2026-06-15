# Realtime Fraud Scoring Service

Потоковая система скоринга мошеннических транзакций. Развивает Домашнее задание 1:
вместо обработки статичного файла сервис скорит **поток транзакций из Kafka**, складывает
результаты в **PostgreSQL** и визуализирует метрики в **Grafana**.

Используется та же ML-логика, что и в соревновании
[teta-ml-1-2025](https://www.kaggle.com/competitions/teta-ml-1-2025): предобученная модель
CatBoost (25 признаков) и препроцессинг на заранее посчитанных артефактах
(`preproc_artifacts.pkl`), поэтому тренировочный датасет в контейнерах не нужен.
Inference выполняется только на CPU

---

## Архитектура

| Сервис | Назначение |
|--------|-----------|
| **zookeeper / kafka** | Шина сообщений для потоковой передачи транзакций |
| **kafka-setup** | Создаёт топики `transactions` и `scoring` при старте |
| **kafka-ui** | Веб-интерфейс для мониторинга Kafka (`:8080`) |
| **interface** | Streamlit UI: имитация потока (отправка строк `test.csv` в Kafka) и просмотр результатов (`:8501`) |
| **fraud_detector** | Читает `transactions`, препроцессинг + инференс CatBoost, пишет результат в `scoring` |
| **scoring_writer** | Читает `scoring`, складывает результаты в витрину `scores` в PostgreSQL |
| **postgres** | Хранилище результатов скоринга (`:5432`) |
| **prometheus** | Сбор метрик сервисов (`:9090`) |
| **grafana** | Дашборды по метрикам и аналитике (`:3000`) |
| **node-exporter** | Метрики хоста (CPU, RAM, диск) |


## Структура проекта

```
realtime_fraud_service/
├── docker-compose.yaml
├── .env.example
├── data/
│   └── sample_transactions.csv      # готовый сэмпл для теста (500 строк, есть фрод)
├── fraud_detector/                  # сервис скоринга (Kafka in/out + ML)
│   ├── app/app.py                   # чтение/запись Kafka + метрики (этап 1)
│   ├── src/preprocessing.py         # препроцессинг (этап 2)
│   ├── src/scorer.py                # инференс модели (этап 3)
│   ├── models/my_catboost.cbm
│   ├── models/preproc_artifacts.pkl
│   ├── Dockerfile
│   └── requirements.txt
├── scoring_writer/                  # запись результатов в Postgres
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── interface/                       # Streamlit UI
│   ├── app.py
│   ├── .streamlit/config.toml
│   ├── Dockerfile
│   └── requirements.txt
├── postgres/init.sql                # создание витрины scores
├── prometheus/prometheus.yml
└── grafana/
    ├── provisioning/datasources/    # Prometheus + PostgreSQL
    ├── provisioning/dashboards/
    └── dashboards/                  # realtime_monitoring.json, fraud_analytics.json
```

Этапы ML-проекта в `fraud_detector` реализованы отдельными скриптами:
**чтение/запись Kafka** (`app/app.py`), **препроцессинг** (`src/preprocessing.py`), **скоринг** (`src/scorer.py`).

---

## Запуск

### Требования
- [Docker](https://docs.docker.com/engine/install/) и [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Поднять все контейнеры

```bash
docker compose up --build
```

Все переменные имеют значения по умолчанию, отдельный `.env` создавать не обязательно.
При желании скопируйте шаблон и измените логины/пароли:

```bash
cp .env.example .env
```

Первый запуск занимает несколько минут (скачивание и сборка образов).

### 2. Доступные сервисы

| Сервис | URL |
|--------|-----|
| Streamlit UI | http://localhost:8501 |
| Kafka UI | http://localhost:8080 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin / admin) |
| PostgreSQL | localhost:5432 |

---

## Как пользоваться

### Имитация потока и скоринг
1. Откройте Streamlit UI: http://localhost:8501
2. Загрузите CSV формата `test.csv` (можно использовать готовый
   `data/sample_transactions.csv`)
3. Задайте число строк и задержку между сообщениями и нажмите **«Отправить»** —
   строки уйдут в Kafka топик `transactions` как поток транзакций
4. `fraud_detector` скорит каждую транзакцию и публикует
   `transaction_id`, `score`, `fraud_flag` в топик `scoring`,
   `scoring_writer` сохраняет их в витрину `scores` PostgreSQL

### Просмотр результатов в UI
Нажмите **«Посмотреть результаты»**:
- **10 последних фродовых транзакций** (`fraud_flag == 1`)
- **гистограмма распределения скоров** последних 100 транзакций

### Дашборды Grafana
В Grafana (http://localhost:3000) provisioning автоматически создаёт два дашборда:

- **Realtime Fraud Monitoring (Prometheus)** - TPS, доля фрода, распределение скоров, скорость записи в БД.
- **Realtime Fraud Analytics (PostgreSQL)** — с фильтрами по **US State** и **Merchant**:
  - плотность распределения скоров
  - TPS обработки транзакций
  - barplot средней доли фрода по категории продукта (`cat_id`) в последних 1000 транзакциях

  Выберите значения в выпадающих списках **US State** / **Merchant** вверху дашборда — графики отфильтруются по выбранным значениям.

---

## Витрина PostgreSQL

Таблица `scores`:

| Поле | Тип | Описание |
|------|-----|----------|
| id | SERIAL | Уникальный ID |
| transaction_id | TEXT | Идентификатор транзакции |
| score | FLOAT | Вероятность мошенничества |
| fraud_flag | INT | 1 — фрод, 0 — норма (порог 0.98) |
| us_state | TEXT | Штат (для аналитики Grafana) |
| merch | TEXT | Мерчендайзер (для аналитики Grafana) |
| cat_id | TEXT | Категория продукта (для аналитики Grafana) |
| amount | FLOAT | Сумма транзакции |
| created_at | TIMESTAMP | Время записи |

Топик `scoring` содержит обязательные поля `transaction_id`, `score`, `fraud_flag` (плюс измерения `us_state`, `merch`, `cat_id`, `amount` для аналитических дашбордов).

---

## Остановка и очистка

```bash
docker compose down        # остановить контейнеры
docker compose down -v     # остановить и удалить тома (БД, метрики, дашборды)
```
