# NYC Taxi Spark HDFS ETL

Локальный мини-кластер Big Data на Docker Compose для ETL-пайплайна на данных **NYC Yellow Taxi**.  
Данные загружаются в **HDFS**, обрабатываются через **PySpark** и сохраняются обратно в HDFS  
в формате **Parquet** с партиционированием по году и месяцу.

---

## Архитектура

```
┌──────────────────────────────────────────────────────────────┐
│                    Docker Compose Network                     │
│                                                              │
│  ┌──────────┐    ┌────────────┐    ┌────────────────────┐   │
│  │ namenode │    │ datanode-1 │    │    datanode-2       │   │
│  │  :9870   │◄───│            │    │                    │   │
│  │  :8020   │    └────────────┘    └────────────────────┘   │
│  └─────┬────┘         HDFS Distributed Storage               │
│        │                                                     │
│        ▼                                                     │
│  ┌──────────────┐    ┌───────────────┐                      │
│  │ spark-master │◄───│ spark-worker  │                      │
│  │    :8080     │    │               │                      │
│  │    :7077     │    └───────────────┘                      │
│  └──────┬───────┘                                           │
│         │                                                    │
│         ▼                                                    │
│  ┌──────────────┐                                           │
│  │   jupyter    │  PySpark ETL Notebook                     │
│  │    :8888     │                                           │
│  └──────────────┘                                           │
└──────────────────────────────────────────────────────────────┘
```

### HDFS Layout

```
/data/taxi/raw/                          ← сырые файлы TLC (Parquet)
/data/taxi/processed/trips/              ← маршруты,  partitionBy(year, month)
/data/taxi/processed/payments/           ← платежи,   partitionBy(year, month)
/data/taxi/processed/time/               ← временные метки, partitionBy(year, month)
```

---

## Стек технологий

| Компонент        | Версия         | Назначение                      |
|-----------------|----------------|----------------------------------|
| Docker Compose  | v2             | оркестрация контейнеров          |
| Hadoop HDFS     | 3.2.1          | распределённое хранилище данных  |
| Apache Spark    | 3.1.1          | вычислительный движок            |
| PySpark         | 3.1.1          | Python API для Spark             |
| Jupyter Lab     | latest         | интерактивная среда разработки   |
| Parquet         | —              | колоночный формат хранения       |

---

## Структура проекта

```
nyc-taxi-spark-hdfs-etl/
├── docker-compose.yml          # сервисы кластера
├── .env                        # переменные окружения
├── .env.example                # шаблон .env
├── .gitignore
├── README.md
│
├── hadoop/
│   ├── hadoop.env              # конфигурация Hadoop для bde2020-образов
│   └── config/
│       ├── core-site.xml       # монтируется в Jupyter ($HADOOP_CONF_DIR)
│       └── hdfs-site.xml
│
├── notebooks/
│   └── kt_nyc_taxi_etl.ipynb  # ETL-ноутбук (контрольная точка)
│
├── src/
│   ├── __init__.py
│   ├── extract.py              # чтение данных из HDFS
│   ├── transform.py            # нормализация и разделение
│   ├── load.py                 # запись в HDFS
│   └── pipeline.py             # точка входа (spark-submit)
│
├── scripts/
│   ├── init_hdfs.sh            # создание директорий в HDFS
│   ├── download_data.sh        # скачивание TLC data → HDFS
│   └── run_pipeline.sh         # запуск ETL через spark-submit
│
└── data/
    └── samples/
        └── sample.csv          # тестовые данные (13 строк)
```

---

## Быстрый старт

### 1. Клонировать репозиторий

```bash
git clone <repo-url>
cd nyc-taxi-spark-hdfs-etl
```

### 2. Создать `.env`

```bash
cp .env.example .env
# при необходимости отредактировать токен и ресурсы Worker
```

### 3. Запустить кластер

```bash
docker compose up -d
```

Дождаться запуска всех сервисов (первый запуск: ~2–3 минуты):

```bash
docker compose ps
```

### 4. Инициализировать HDFS

```bash
docker exec namenode bash /scripts/init_hdfs.sh
```

### 5. Скачать данные NYC Yellow Taxi

```bash
# Q1 за 2019, 2020, 2021 (по ~100–300 MB каждый файл)
docker exec namenode bash /scripts/download_data.sh

# Или скачать только один месяц (для быстрого теста):
docker exec -e YEARS="2019" -e MONTHS="1" namenode bash /scripts/download_data.sh
```

### 6. Открыть Jupyter Notebook

Перейти по адресу: **http://localhost:8888**  
Токен: `taxi-etl-2024` (задаётся в `.env`)

Открыть `work/notebooks/kt_nyc_taxi_etl.ipynb` и выполнить ячейки.

---

## Веб-интерфейсы

| Сервис          | URL                       |
|-----------------|---------------------------|
| Jupyter Lab     | http://localhost:8888     |
| HDFS NameNode   | http://localhost:9870     |
| Spark Master    | http://localhost:8080     |

---

## Команды для работы с HDFS

```bash
# Проверить корень HDFS
docker exec namenode hdfs dfs -ls /

# Посмотреть raw-данные
docker exec namenode hdfs dfs -ls /data/taxi/raw

# Посмотреть обработанные данные
docker exec namenode hdfs dfs -ls /data/taxi/processed

# Просмотреть партиции trips
docker exec namenode hdfs dfs -ls /data/taxi/processed/trips

# Размер данных
docker exec namenode hdfs dfs -du -s -h /data/taxi
```

---

## Запуск пайплайна через spark-submit

```bash
docker exec spark-master \
  spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 \
    --conf spark.executor.memory=2g \
    --name "NYC Taxi ETL Pipeline" \
    /home/jovyan/work/src/pipeline.py
```

Или через скрипт:

```bash
# Скрипт монтируется в контейнер spark-master
docker exec spark-master bash /scripts/run_pipeline.sh
```

---

## Описание слоёв

### raw — сырые данные

Исходные файлы TLC Trip Record Data в формате Parquet без каких-либо изменений.  
Принцип «append-only»: данные никогда не удаляются и не перезаписываются.

```
hdfs://namenode:8020/data/taxi/raw/yellow_tripdata_2019-01.parquet
hdfs://namenode:8020/data/taxi/raw/yellow_tripdata_2020-01.parquet
...
```

### processed — нормализованные данные

Результат ETL-пайплайна: очищенные, типизированные данные, разделённые по доменам.

```
hdfs://namenode:8020/data/taxi/processed/trips/year=2019/month=1/
hdfs://namenode:8020/data/taxi/processed/trips/year=2019/month=2/
...
```

### Зачем партиционирование?

`partitionBy("year", "month")` позволяет Spark при запросе вида  
`WHERE year=2020 AND month=3` читать **только нужную партицию**,  
а не сканировать весь датасет — это значительно ускоряет аналитические запросы.

---

## ETL: что происходит внутри

```
raw CSV/Parquet
      │
      ▼
  cast_columns()        # tpep_pickup_datetime → TimestampType
      │                 # total_amount → DoubleType, etc.
      ▼
  clean_data()          # удаление null-дат
      │                 # фильтр: trip_distance > 0
      │                 #          passenger_count > 0
      │                 #          total_amount > 0
      ▼
  add_time_columns()    # year, month, day, hour из pickup_datetime
      │
      ├──► trips_df     → HDFS processed/trips/
      ├──► payments_df  → HDFS processed/payments/
      └──► time_df      → HDFS processed/time/
```

---

## Результат

После успешного запуска пайплайна в HDFS появляются три нормализованных датасета:

- **trips** — данные о маршрутах (откуда/куда, дистанция, пассажиры)
- **payments** — финансовые данные (тариф, чаевые, тип оплаты)
- **time** — временны́е метки для анализа пиков нагрузки

Данные хранятся в формате Parquet, готовы к аналитике через PySpark SQL,  
Spark ML или любой другой инструмент, поддерживающий HDFS.

---

## Остановка кластера

```bash
docker compose down

# Удалить вместе с данными (volumes)
docker compose down -v
```
