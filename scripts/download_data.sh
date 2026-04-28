#!/usr/bin/env bash
# скачивает данные NYC Yellow Taxi и загружает в HDFS
# источник: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
#
# параметры (env vars):
#   YEARS   -- годы (по умолчанию: 2019 2020 2021)
#   MONTHS  -- месяцы (по умолчанию: все 12)
#
# примеры:
#   docker exec namenode bash /scripts/download_data.sh
#   docker exec -e YEARS="2021" -e MONTHS="1 2 3" namenode bash /scripts/download_data.sh

set -euo pipefail

YEARS="${YEARS:-2019 2020 2021}"
MONTHS="${MONTHS:-1 2 3 4 5 6 7 8 9 10 11 12}"
TMP_DIR="/tmp/taxi_data"
HDFS_RAW="hdfs://namenode:8020/data/taxi/raw"
BASE_URL="https://d37ci6vzurychx.cloudfront.net/trip-data"

mkdir -p "$TMP_DIR"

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

    # файл уже есть в HDFS -- пропускаем
    if hdfs dfs -test -f "$hdfs_path" 2>/dev/null; then
        echo "  пропуск: $filename (уже в HDFS)"
        ok=$((ok + 1))
        return 0
    fi

    echo "  скачиваем: $filename"
    if curl -L --fail --connect-timeout 30 --max-time 600 --output "$tmp_file" "$url"; then
        local size
        size=$(du -sh "$tmp_file" | cut -f1)
        echo "  загружаем в HDFS: $filename ($size)"
        hdfs dfs -put "$tmp_file" "$hdfs_path"
        rm -f "$tmp_file"
        ok=$((ok + 1))
    else
        echo "  ошибка: не удалось скачать $filename"
        rm -f "$tmp_file"
        fail=$((fail + 1))
    fi
}

echo "загрузка NYC Yellow Taxi: годы=$YEARS месяцы=$MONTHS"
echo ""

for year in $YEARS; do
    echo "год $year:"
    for month in $MONTHS; do
        download_and_upload "$year" "$month"
    done
done

echo ""
echo "результат: успешно=$ok  ошибок=$fail"

if [ "$fail" -gt 0 ]; then
    echo "предупреждение: $fail файл(ов) не удалось скачать"
    exit 1
fi
