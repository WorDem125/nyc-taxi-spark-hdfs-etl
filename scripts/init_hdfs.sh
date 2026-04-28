#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# init_hdfs.sh — инициализация структуры директорий в HDFS
#
# Запуск:
#   docker exec namenode bash /scripts/init_hdfs.sh
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

NAMENODE_URL="http://namenode:9870"
MAX_RETRIES=30
RETRY_INTERVAL=5

# ── Ожидаем запуска NameNode ──────────────────────────────────────────────────
echo "Ожидание запуска HDFS NameNode..."
attempt=0
until hdfs dfs -ls / >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge "$MAX_RETRIES" ]; then
        echo "ERROR: HDFS не запустился за $((MAX_RETRIES * RETRY_INTERVAL)) секунд."
        exit 1
    fi
    echo "  HDFS не готов, попытка $attempt/$MAX_RETRIES... (ждём ${RETRY_INTERVAL}с)"
    sleep "$RETRY_INTERVAL"
done

echo "HDFS NameNode готов."

# ── Создаём структуру директорий ─────────────────────────────────────────────
echo ""
echo "Создание директорий в HDFS..."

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
        echo "  Уже существует: $dir"
    else
        hdfs dfs -mkdir "$dir"
        echo "  Создана: $dir"
    fi
done

# ── Открываем права (для упрощённой работы в dev-среде) ──────────────────────
hdfs dfs -chmod -R 777 /data
echo ""
echo "Права на /data: 777 (dev-режим)"

# ── Итоговая структура ────────────────────────────────────────────────────────
echo ""
echo "Структура HDFS /data:"
hdfs dfs -ls -R /data

echo ""
echo "Инициализация HDFS завершена успешно."
