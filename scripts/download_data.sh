#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# download_data.sh — скачивание данных NYC Yellow Taxi и загрузка в HDFS
#
# Источник: TLC Trip Record Data (официальные данные NYC)
#   https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
# Файлы в формате Parquet (~100–500 MB каждый).
#
# Запуск:
#   docker exec namenode bash /scripts/download_data.sh
#
# Параметры (env vars):
#   YEARS   — годы для скачивания (по умолчанию: 2019 2020 2021)
#   MONTHS  — месяцы (по умолчанию: все 12 месяцев)
#
# Примеры:
#   docker exec namenode bash /scripts/download_data.sh
#   docker exec -e YEARS="2021" -e MONTHS="1 2 3" namenode bash /scripts/download_data.sh
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

YEARS="${YEARS:-2019 2020 2021}"
MONTHS="${MONTHS:-1 2 3 4 5 6 7 8 9 10 11 12}"
TMP_DIR="/tmp/taxi_data"
HDFS_RAW="hdfs://namenode:8020/data/taxi/raw"
BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"

mkdir -p "$TMP_DIR"

# ── Счётчики ──────────────────────────────────────────────────────────────────
ok=0
fail=0

download_and_upload() {
    local year="$1"
    local month="$2"
    local mm
    mm=$(printf "%02d" "$month")
    local filename="yellow_tripdata_${year}-${mm}.parquet"
    local url="${BASE_URL}/${filename}"
    local tmp_file="${TMP_DIR}/${filename}"
    local hdfs_path="${HDFS_RAW}/${filename}"

    # Пропускаем, если уже загружено в HDFS
    if hdfs dfs -test -f "$hdfs_path" 2>/dev/null; then
        echo "  [SKIP]  $filename — уже в HDFS"
        ok=$((ok + 1))
        return 0
    fi

    echo "  [GET]   $filename ← $url"
    if curl -L --fail --connect-timeout 30 --max-time 600 --output "$tmp_file" "$url"; then
        local size
        size=$(du -sh "$tmp_file" | cut -f1)
        echo "  [OK]    Скачано: $size"
        echo "  [HDFS]  Загрузка → $hdfs_path"
        hdfs dfs -put "$tmp_file" "$hdfs_path"
        echo "  [DEL]   Удаление временного файла: $tmp_file"
        rm -f "$tmp_file"
        ok=$((ok + 1))
    else
        echo "  [FAIL]  Не удалось скачать $filename"
        rm -f "$tmp_file"
        fail=$((fail + 1))
    fi
}

# ── Основной цикл ─────────────────────────────────────────────────────────────
echo "========================================"
echo " NYC Yellow Taxi — Скачивание данных"
echo " Годы:   $YEARS"
echo " Месяцы: $MONTHS"
echo "========================================"
echo ""

for year in $YEARS; do
    echo "── Год: $year ─────────────────────────────"
    for month in $MONTHS; do
        download_and_upload "$year" "$month"
    done
done

# ── Итог ──────────────────────────────────────────────────────────────────────
echo ""
echo "========================================"
echo " Результат: OK=$ok  FAIL=$fail"
echo "========================================"
echo ""
echo "Файлы в HDFS raw-слое:"
hdfs dfs -ls "$HDFS_RAW" 2>/dev/null || echo "(директория пуста или не существует)"

if [ "$fail" -gt 0 ]; then
    echo ""
    echo "WARNING: $fail файл(ов) не удалось скачать."
    exit 1
fi
