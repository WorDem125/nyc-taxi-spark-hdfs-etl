#!/usr/bin/env bash
# создаёт структуру директорий в HDFS
# вызывается из start.sh: docker exec namenode bash /scripts/init_hdfs.sh

set -euo pipefail

MAX_RETRIES=30
RETRY_INTERVAL=5

# ждём пока namenode выйдет из safe mode
echo "ожидание HDFS NameNode..."
attempt=0
until hdfs dfs -ls / >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge "$MAX_RETRIES" ]; then
        echo "ошибка: HDFS не запустился за $((MAX_RETRIES * RETRY_INTERVAL)) секунд"
        exit 1
    fi
    echo "  попытка $attempt/$MAX_RETRIES..."
    sleep "$RETRY_INTERVAL"
done
echo "HDFS готов"

# создаём директории если их ещё нет
DIRS=(
    /data
    /data/taxi
    /data/taxi/raw
    /data/taxi/processed
    /data/taxi/processed/trips
    /data/taxi/processed/payments
    /data/taxi/processed/time
)

for dir in "${DIRS[@]}"; do
    if hdfs dfs -test -d "$dir" 2>/dev/null; then
        echo "  уже есть: $dir"
    else
        hdfs dfs -mkdir "$dir"
        echo "  создана:  $dir"
    fi
done

hdfs dfs -chmod -R 777 /data
echo "инициализация завершена"
