# NYC Taxi — Spark + HDFS ETL Pipeline

ETL-пайплайн для обработки данных NYC Yellow Taxi на локальном Big Data кластере.  
Данные загружаются в HDFS, обрабатываются через PySpark и сохраняются обратно в HDFS  
в формате Parquet с партиционированием по году и месяцу.

**Объём данных:** 36 файлов · 2 ГБ raw · **140 млн строк** · 4.8 ГБ processed

---

## Стек технологий

| Компонент     | Версия  | Роль                                    |
|---------------|---------|-----------------------------------------|
| Apache Hadoop | 3.2.1   | распределённое хранилище (HDFS)         |
| Apache Spark  | 3.5.0   | распределённая обработка данных         |
| PySpark       | 3.5.0   | Python API для Spark                    |
| Python        | 3.11    | язык разработки                         |
| Jupyter Lab   | latest  | интерактивная среда, исследование данных|
| Docker Compose| v2      | оркестрация кластера                    |
| Parquet       | —       | колоночный формат хранения              |

---

## Архитектура

Кластер поднимается в Docker Compose и состоит из шести контейнеров, объединённых в одну сеть:

```
                        ┌─────────────────────────────────────┐
                        │         bigdata-net (bridge)         │
                        │                                      │
  ┌──────────────────────────────────────────────────────────┐ │
  │                   HDFS (Hadoop 3.2.1)                    │ │
  │                                                          │ │
  │   namenode :9870 :8020  ──► datanode-1                   │ │
  │                          └► datanode-2                   │ │
  └──────────────────────────────────────────────────────────┘ │
                        │                                      │
  ┌──────────────────────────────────────────────────────────┐ │
  │               Spark Standalone (3.5.0)                   │ │
  │                                                          │ │
  │   spark-master :8080 :7077  ──► spark-worker             │ │
  └──────────────────────────────────────────────────────────┘ │
                        │                                      │
  ┌──────────────────────────────────────────────────────────┐ │
  │              Jupyter Lab :8888                           │ │
  │   интерактивная работа с PySpark / исследование данных   │ │
  └──────────────────────────────────────────────────────────┘ │
                        └─────────────────────────────────────┘
```

Все три Spark-контейнера (`spark-master`, `spark-worker`, `jupyter`) используют один образ  
`jupyter/pyspark-notebook:latest` — одинаковый Python 3.11 и Spark 3.5.0, никакого конфликта версий.

---

## Структура HDFS

```
/data/taxi/
├── raw/                              ← исходные файлы TLC (Parquet, без изменений)
│   ├── yellow_tripdata_2019-01.parquet
│   ├── yellow_tripdata_2019-02.parquet
│   └── ...  (36 файлов, 2019–2021)
│
└── processed/                        ← результат ETL
    ├── trips/                        ← маршруты
    │   ├── year=2019/month=1/
    │   ├── year=2019/month=2/
    │   └── ...
    ├── payments/                     ← финансы
    │   └── year=.../month=.../
    └── time/                         ← временные метки
        └── year=.../month=.../
```

Партиционирование `partitionBy("year", "month")` позволяет Spark при запросе  
`WHERE year=2020 AND month=3` читать только нужную партицию вместо полного сканирования.

---

## Схема данных

**raw** — исходная схема TLC Trip Record:

| Поле                   | Тип             | Описание                  |
|------------------------|-----------------|---------------------------|
| VendorID               | long            | ID провайдера             |
| tpep_pickup_datetime   | timestamp       | время начала поездки      |
| tpep_dropoff_datetime  | timestamp       | время окончания           |
| passenger_count        | double → int    | количество пассажиров     |
| trip_distance          | double          | дистанция (мили)          |
| PULocationID           | long            | зона посадки              |
| DOLocationID           | long            | зона высадки              |
| payment_type           | long            | тип оплаты                |
| fare_amount            | double          | тариф                     |
| tip_amount             | double          | чаевые                    |
| total_amount           | double          | итого                     |

**processed** — три нормализованные таблицы, связанные через `trip_id`:

| Таблица    | Поля                                                                   |
|------------|------------------------------------------------------------------------|
| trips      | trip_id, VendorID, passenger_count, trip_distance, PULocationID, DOLocationID, year, month |
| payments   | trip_id, payment_type, fare_amount, tip_amount, total_amount, year, month |
| time       | trip_id, tpep_pickup_datetime, year, month, day, hour                  |

---

## ETL пайплайн

```
HDFS raw (Parquet, 36 файлов)
        │
        ▼  read_raw_data()
  DataFrame — 140 151 844 строк
        │
        ▼  clean_data()
  фильтрация: trip_distance > 0, fare_amount не null,
              дата не null, год в диапазоне 2019–2021
  результат: 138 657 442 строк (удалено 1 494 402)
        │
        ▼  normalize_data()
  приведение типов (double → int/double),
  добавление полей: year, month, day, hour, trip_id
        │
        ▼  split_categories()
        ├──► trips_df     ──► HDFS processed/trips/
        ├──► payments_df  ──► HDFS processed/payments/
        └──► time_df      ──► HDFS processed/time/
                              partitionBy("year", "month")
```

---

## Структура репозитория

```
nyc-taxi-spark-hdfs-etl/
├── docker-compose.yml          # описание кластера
├── .env                        # переменные окружения (не в git)
├── .env.example                # шаблон
├── start.sh                    # запуск одной командой
│
├── hadoop/
│   ├── hadoop.env              # конфигурация для bde2020-образов
│   └── config/
│       ├── core-site.xml       # монтируется в Spark/Jupyter контейнеры
│       └── hdfs-site.xml
│
├── src/
│   ├── pipeline.py             # точка входа spark-submit
│   ├── extract.py              # чтение из HDFS
│   ├── transform.py            # очистка, нормализация, разделение
│   └── load.py                 # запись в HDFS
│
├── scripts/
│   ├── init_hdfs.sh            # создание директорий в HDFS
│   ├── download_data.sh        # скачивание TLC data → HDFS
│   └── run_pipeline.sh         # запуск spark-submit внутри кластера
│
├── notebooks/
│   └── nyc_taxi_etl.ipynb      # исследование данных, прототипирование ETL
│
└── screenshots/                # скриншоты этапов работы
```

---

## Быстрый старт

### Требования

- Docker Desktop (с включённым Compose v2)
- 8+ ГБ оперативной памяти для Docker
- ~10 ГБ свободного места на диске

### Запуск одной командой

```bash
git clone <repo-url>
cd nyc-taxi-spark-hdfs-etl

cp .env.example .env

bash start.sh
```

Скрипт последовательно:
1. поднимает Docker-кластер
2. дожидается готовности HDFS
3. создаёт структуру директорий
4. скачивает 36 Parquet-файлов TLC (2019–2021) в HDFS
5. сбрасывает Spark Worker для чистого старта
6. запускает ETL через spark-submit

**Первый запуск** займёт ~1.5–2 часа (загрузка 2 ГБ данных + обработка 140 млн строк).  
**Повторный запуск** (данные уже в HDFS):

```bash
SKIP_DOWNLOAD=1 bash start.sh   # ~20–25 минут
```

Быстрый тест на одном квартале:

```bash
YEARS="2021" MONTHS="1 2 3" bash start.sh
```

После завершения:

| Сервис      | URL                                          |
|-------------|----------------------------------------------|
| Jupyter Lab | http://localhost:8888  (токен: `taxi-etl-2024`) |
| HDFS UI     | http://localhost:9870                        |
| Spark UI    | http://localhost:8080                        |

---

## Переменные окружения

Файл `.env` (создаётся из `.env.example`):

```env
CLUSTER_NAME=taxi-cluster
JUPYTER_TOKEN=taxi-etl-2024
SPARK_WORKER_MEMORY=2g
SPARK_WORKER_CORES=2
```

---

## Скриншоты

### Кластер запущен — все контейнеры healthy

![docker containers](screenshots/1_docker_containers.png)

### Инициализация структуры HDFS

![hdfs init](screenshots/2_hdfs_initialization.png)

### Загрузка raw-данных — 36 файлов, 2 ГБ

![hdfs raw data](screenshots/3_hdfs_raw_data.png)

### Spark Master UI — пайплайн выполняется

![spark cluster](screenshots/spark_cluster_execution.png)

### Результат в HDFS — партиционированные Parquet-файлы (Web UI)

![hdfs partitioned](screenshots/hdfs_partitioned_data.png)

### Структура партиций в терминале — trips/year=2019/month=1..12

![hdfs partitions terminal](screenshots/hdfs_partition_structure_terminal.png)

---

## Jupyter Notebook

Ноутбук `notebooks/nyc_taxi_etl.ipynb` содержит полный исследовательский цикл,  
который лёг в основу production-кода:

- подключение к Spark-кластеру через `SparkSession`
- чтение 140 млн строк из HDFS raw-слоя
- первичный анализ схемы и структуры данных
- очистка: фильтрация нулевых дистанций, null-значений, некорректных дат
- нормализация: приведение типов, генерация временных признаков (`year`, `month`, `day`, `hour`)
- разделение на три логических таблицы: **trips**, **payments**, **time**
- запись в HDFS с партиционированием и проверка результата

Ноутбук удобен для экспериментов и отладки; финальная версия логики вынесена в `src/`.

---

## Полезные команды

```bash
# состояние кластера
docker compose ps

# проверить содержимое HDFS
docker exec namenode hdfs dfs -ls /data/taxi/raw
docker exec namenode hdfs dfs -ls /data/taxi/processed

# размер данных
docker exec namenode hdfs dfs -du -h /data/taxi

# структура партиций
docker exec namenode hdfs dfs -ls /data/taxi/processed/trips/year=2019

# логи пайплайна
docker logs spark-master --tail 50

# перезапустить только пайплайн (без перекачки данных)
SKIP_DOWNLOAD=1 bash start.sh
```

---

## Остановка

```bash
# остановить контейнеры, данные в volumes сохраняются
docker compose down

# остановить и удалить все данные (HDFS volumes)
docker compose down -v
```
