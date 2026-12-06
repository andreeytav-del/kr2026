"""Sidecar-агент: aggregates zond samples, publishes Prometheus metrics
and passes the applied rate limit to the shared policy volume.

Единая точка записи — объекты Gauge из prometheus_client.
Единая точка чтения — /metrics через generate_latest().

Не добавляйте словарь SAMPLES обратно: ручной рендер строк уже не
используется и снова приведёт к пустым метрикам при успешных POST /samples.
"""
import os
import pathlib
import threading
import time

from fastapi import FastAPI, HTTPException
from fastapi.responses import Response
from pydantic import BaseModel, Field
from prometheus_client import CONTENT_TYPE_LATEST, Gauge, generate_latest

app = FastAPI(title="mpi-monitor-agent")

POLICY_FILE = pathlib.Path(os.environ.get("POLICY_FILE", "/run/mpi-policy/limit"))

# Оставляем для обратной совместимости, если другой код читает эту переменную.
APPLIED_LIMIT = None

# --- Метрики -------------------------------------------------------------
# Регистрируются в глобальном REGISTRY; /metrics отдаёт этот же реестр.
MSG_RATE = Gauge("mpi_msg_rate", "Message rate", ["rank"])
CALL_DURATION_MS = Gauge("mpi_call_duration_ms", "Call duration ms", ["rank"])
PENDING_SENDS = Gauge("mpi_pending_sends", "Pending sends", ["rank"])
THROTTLE_DELAY_S = Gauge(
    "mpi_throttle_delay_seconds", "Throttle delay seconds", ["rank"]
)
APPLIED_RATE_LIMIT = Gauge(
    "mpi_applied_rate_limit", "Applied rate limit, msg/s"
)

# --- Уборщик устаревших серий -------------------------------------------
# Зонд шлёт выборки приблизительно раз в секунду. Если ранг замолчал
# (прогон завершён), его серии нужно удалить: иначе Gauge вечно отдаёт
# последнее значение, и контроллер строит базовую линию по прошлому прогону.
SILENCE_S = 10.0  # запас относительно scrape_interval=5s в prometheus.yml
_last_seen = {}   # rank -> time.monotonic()
_seen_lock = threading.Lock()


def _touch(rank):
    """Отметить время последней выборки от ранга."""
    with _seen_lock:
        _last_seen[rank] = time.monotonic()


def _janitor():
    """Раз в секунду удалять серии рангов, которые молчат дольше SILENCE_S."""
    while True:
        time.sleep(1.0)
        now = time.monotonic()
        with _seen_lock:
            stale = [
                rank for rank, seen_at in _last_seen.items()
                if now - seen_at > SILENCE_S
            ]
            for rank in stale:
                _last_seen.pop(rank, None)

        for rank in stale:
            for gauge in (
                MSG_RATE,
                CALL_DURATION_MS,
                PENDING_SENDS,
                THROTTLE_DELAY_S,
            ):
                try:
                    gauge.remove(rank)  # rank уже строкой, как в labels(...)
                except Exception:
                    pass


threading.Thread(
    target=_janitor, daemon=True, name="stale-series-janitor"
).start()

# --- Модель выборки ------------------------------------------------------
class Sample(BaseModel):
    rank: int = Field(ge=0)
    msg_rate: float = Field(ge=0)
    call_duration_ms: float = Field(ge=0)
    pending_sends: int = Field(ge=0)
    throttle_delay_s: float = Field(ge=0)


# --- Эндпоинты -----------------------------------------------------------
@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/samples")
async def samples(sample: Sample):
    """Принять выборку зонда и записать её в Gauge."""
    rank = str(sample.rank)

    MSG_RATE.labels(rank=rank).set(sample.msg_rate)
    CALL_DURATION_MS.labels(rank=rank).set(sample.call_duration_ms)
    PENDING_SENDS.labels(rank=rank).set(sample.pending_sends)
    THROTTLE_DELAY_S.labels(rank=rank).set(sample.throttle_delay_s)

    _touch(rank)
    return {"ok": True}


@app.post("/policy")
def apply_policy(limit: float):
    """Применить новый предел интенсивности и записать его в общий том."""
    global APPLIED_LIMIT

    if not 0.0 < limit <= 1e18:
        raise HTTPException(status_code=400, detail="limit must be positive")

    POLICY_FILE.parent.mkdir(parents=True, exist_ok=True)
    POLICY_FILE.write_text(f"{limit}\n", encoding="utf-8")

    APPLIED_LIMIT = limit
    APPLIED_RATE_LIMIT.set(limit)
    return {"applied_limit": limit}


@app.get("/metrics")
def metrics():
    """Prometheus scrape endpoint.

    Никакого ручного рендера: generate_latest() отдаёт текущее состояние
    реестра, в который пишут /samples и /policy.
    """
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
