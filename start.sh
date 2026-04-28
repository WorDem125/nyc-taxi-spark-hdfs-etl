#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# start.sh — единая точка запуска всего проекта
#
# Использование:
#   bash start.sh                                     — полный запуск
#   YEARS="2021" MONTHS="1 2 3" bash start.sh         — только Q1 2021
#   SKIP_DOWNLOAD=1 bash start.sh                     — пропустить загрузку
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

YEARS="${YEARS:-2019 2020 2021}"
MONTHS="${MONTHS:-1 2 3 4 5 6 7 8 9 10 11 12}"
SKIP_DOWNLOAD="${SKIP_DOWNLOAD:-0}"

log()  { echo ""; echo "▶  $*"; }
ok()   { echo "   ✓  $*"; }
warn() { echo "   ⚠  $*"; }

echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║      NYC Taxi Spark HDFS ETL — Запуск           ║"
echo "╚══════════════════════════════════════════════════╝"

# ── 1. Docker Compose ─────────────────────────────────────────────────────────
log "Запуск Docker-кластера..."
docker compose up -d
ok "Контейнеры запущены"

# ── 2. Ожидание HDFS ──────────────────────────────────────────────────────────
log "Ожидание готовности HDFS NameNode..."
attempt=0
until docker exec namenode hdfs dfs -ls / >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 40 ] && echo "ERROR: HDFS не запустился за $((40 * 5)) сек" && exit 1
    printf "   ожидание... %ds\r" $((attempt * 5))
    sleep 5
done
ok "HDFS NameNode готов"

# ── 3. Инициализация структуры HDFS ──────────────────────────────────────────
log "Инициализация директорий HDFS..."
docker exec namenode bash /scripts/init_hdfs.sh
ok "Структура HDFS создана"

# ── 4. Загрузка данных ────────────────────────────────────────────────────────
if [ "$SKIP_DOWNLOAD" = "1" ]; then
    warn "Загрузка данных пропущена (SKIP_DOWNLOAD=1)"
else
    log "Загрузка данных NYC Yellow Taxi (годы: $YEARS, месяцы: $MONTHS)..."
    echo "   (файлы уже в HDFS будут пропущены автоматически)"
    docker exec \
        -e YEARS="$YEARS" \
        -e MONTHS="$MONTHS" \
        namenode bash /scripts/download_data.sh
    ok "Данные загружены в HDFS"
fi

# ── 5. Ожидание Spark Master ──────────────────────────────────────────────────
log "Ожидание готовности Spark Master..."
attempt=0
until docker exec spark-master curl -sf http://localhost:8080 >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 20 ] && echo "ERROR: Spark Master не запустился" && exit 1
    printf "   ожидание... %ds\r" $((attempt * 5))
    sleep 5
done
ok "Spark Master готов"

# ── 6. Освобождение Spark-ресурсов ────────────────────────────────────────────
# Перед запуском пайплайна гарантируем что воркер чистый.
# Если в Jupyter осталась активная SparkSession — она займёт все ядра воркера
# и spark-submit зависнет с "Initial job has not accepted any resources".
log "Освобождение Spark-ресурсов..."

# Завершаем любую pyspark-сессию в Jupyter
docker exec jupyter bash -c "pkill -f 'pyspark-shell' 2>/dev/null || true"

# Перезапускаем воркер — он немедленно переподключится к мастеру чистым
docker compose restart spark-worker >/dev/null 2>&1

# Ждём пока воркер зарегистрируется у мастера.
# В JSON-ответе /json поле "state" есть только у воркеров (не у мастера).
# Если workers:[] — поля нет; если workers:[{...}] — есть.
attempt=0
until docker exec spark-master bash -c \
        "curl -sf http://localhost:8080/json/ 2>/dev/null | grep -q '\"state\"'" 2>/dev/null; do
    attempt=$((attempt + 1))
    [ "$attempt" -gt 24 ] && echo "ERROR: Spark Worker не зарегистрировался" && exit 1
    printf "   ожидание воркера... %ds\r" $((attempt * 5))
    sleep 5
done
ok "Spark Worker свободен и готов"

# ── 7. Запуск ETL пайплайна ───────────────────────────────────────────────────
log "Запуск ETL пайплайна (spark-submit)..."
docker exec spark-master bash /scripts/run_pipeline.sh
ok "ETL пайплайн завершён"

# ── Итог ──────────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════════════╗"
echo "║              Готово!                            ║"
echo "╠══════════════════════════════════════════════════╣"
echo "║  Jupyter   → http://localhost:8888              ║"
echo "║  HDFS UI   → http://localhost:9870              ║"
echo "║  Spark UI  → http://localhost:8080              ║"
echo "║  Токен     → taxi-etl-2024                      ║"
echo "╚══════════════════════════════════════════════════╝"
echo ""
