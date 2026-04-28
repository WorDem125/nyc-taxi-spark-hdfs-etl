#!/usr/bin/env bash
# запуск всего проекта одной командой
#
# использование:
#   bash start.sh
#   YEARS="2021" MONTHS="1 2 3" bash start.sh   -- быстрый тест на Q1 2021
#   SKIP_DOWNLOAD=1 bash start.sh               -- пропустить загрузку данных

set -euo pipefail

YEARS="${YEARS:-2019 2020 2021}"
MONTHS="${MONTHS:-1 2 3 4 5 6 7 8 9 10 11 12}"
SKIP_DOWNLOAD="${SKIP_DOWNLOAD:-0}"

echo ""
echo "NYC Taxi Spark HDFS ETL -- запуск"
echo ""

# поднимаем кластер
echo "запускаем docker-кластер..."
docker compose up -d

# ждём пока namenode выйдет в ready
echo "ожидание HDFS NameNode..."
attempt=0
until docker exec namenode hdfs dfs -ls / >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 40 ] && echo "ошибка: HDFS не запустился" && exit 1
    sleep 5
done
echo "HDFS готов"

# создаём структуру директорий
echo "инициализация директорий HDFS..."
docker exec namenode bash /scripts/init_hdfs.sh
echo "директории созданы"

# загружаем исходные данные (пропускаем если уже есть)
if [ "$SKIP_DOWNLOAD" = "1" ]; then
    echo "загрузка данных пропущена (SKIP_DOWNLOAD=1)"
else
    echo "загрузка NYC Yellow Taxi (годы: $YEARS, месяцы: $MONTHS)..."
    docker exec \
        -e YEARS="$YEARS" \
        -e MONTHS="$MONTHS" \
        namenode bash /scripts/download_data.sh
    echo "данные загружены в HDFS"
fi

# ждём spark master
echo "ожидание Spark Master..."
attempt=0
until docker exec spark-master curl -sf http://localhost:8080 >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 20 ] && echo "ошибка: Spark Master не запустился" && exit 1
    sleep 5
done
echo "Spark Master готов"

# перезапускаем воркер перед запуском пайплайна, чтобы гарантированно
# освободить ресурсы -- если в jupyter осталась активная sparksession,
# она занимает все ядра и spark-submit зависает
echo "сброс spark-worker..."
docker exec jupyter bash -c "pkill -f 'pyspark-shell' 2>/dev/null || true"
docker compose restart spark-worker >/dev/null 2>&1
attempt=0
until docker exec spark-master bash -c \
        "curl -sf http://localhost:8080/json/ 2>/dev/null | grep -q '\"state\"'" 2>/dev/null; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 24 ] && echo "ошибка: spark-worker не зарегистрировался" && exit 1
    sleep 5
done
echo "spark-worker готов"

# запускаем ETL
echo "запуск ETL пайплайна..."
docker exec spark-master bash /scripts/run_pipeline.sh
echo "пайплайн завершён"

echo ""
echo "готово!"
echo "  Jupyter  -- http://localhost:8888  (токен: taxi-etl-2024)"
echo "  HDFS UI  -- http://localhost:9870"
echo "  Spark UI -- http://localhost:8080"
echo ""
