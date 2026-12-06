"""Опрос Prometheus, принятие решения и передача политики агентам."""
import asyncio
import contextlib
import logging
import os
import statistics
import time

import httpx
from fastapi import FastAPI

from policy import Baseline, Features, StateMachine, conditions

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("controller")

PROM_URL = os.environ.get("PROM_URL", "http://prometheus:9090")
EVAL_INTERVAL_S = float(os.environ.get("EVAL_INTERVAL_S", "5"))
APPLY_TIMEOUT_S = float(os.environ.get("APPLY_TIMEOUT_S", "2"))
AGENT_URLS = [u for u in os.environ.get("AGENT_URLS", "").split(",") if u]
BASELINE_WINDOWS = 6
UNLIMITED_RATE = 1e12  # снятие ограничения


async def query(client, expression):
    response = await client.get(f"{PROM_URL}/api/v1/query", params={"query": expression})
    response.raise_for_status()
    return response.json()["data"]["result"]


async def collect(client):
    """Возвращает агрегированные по задаче признаки (худшие значения)."""
    rates = await query(client, "last_over_time(mpi_msg_rate[10s])")
    durations = await query(client, "max_over_time(mpi_call_duration_ms[10s])")
    pending = await query(client, "max_over_time(mpi_pending_sends[10s])")
    if not rates:
        return None
    return Features(
        msg_rate=max(float(m["value"][1]) for m in rates),
        call_duration_ms=max(float(m["value"][1]) for m in durations) if durations else 0.0,
        pending_sends=int(max(float(m["value"][1]) for m in pending)) if pending else 0,
    )


async def apply_limit(client, limit):
    """Идемпотентная передача политики всем агентам задачи."""
    if not AGENT_URLS:
        log.warning("AGENT_URLS не задан, политика не передана")
        return
    results = await asyncio.gather(
        *(client.post(f"{url}/policy", params={"limit": limit}) for url in AGENT_URLS),
        return_exceptions=True,
    )
    failed = sum(isinstance(r, Exception) for r in results)
    if failed:
        log.warning("политика не применена на %d агентах", failed)


async def main():
    log.info("контроллер запущен: prom=%s агенты=%s", PROM_URL, AGENT_URLS)
    start_time = time.monotonic()
    machine = StateMachine()
    baseline = None
    samples = []
    prev_state = "NORMAL"
    async with httpx.AsyncClient(timeout=APPLY_TIMEOUT_S) as client:
        while True:
            try:
                features = await collect(client)
            except httpx.HTTPError:
                await asyncio.sleep(EVAL_INTERVAL_S)
                continue  # отсутствие метрик не считается признаком перегрузки
            if features is not None:
                if baseline is None:
                    if time.monotonic() - start_time < 30:
                        await asyncio.sleep(EVAL_INTERVAL_S)
                        continue
                    samples.append(features)
                    if len(samples) >= BASELINE_WINDOWS:
                        baseline = Baseline(
                            statistics.median(s.msg_rate for s in samples),
                            statistics.median(s.call_duration_ms for s in samples),
                        )
                        log.info(
                            "базовая линия: rate=%.1f msg/s duration=%.2f ms (%d окон)",
                            baseline.msg_rate, baseline.call_duration_ms, len(samples),
                        )
                else:
                    hits = sum(conditions(features, baseline).values())
                    state = machine.step(hits)
                    if state != prev_state:
                        if state == "NORMAL":
                            limit = UNLIMITED_RATE
                        elif state == "WARNING":
                            limit = baseline.msg_rate * 1.5
                        else:  # CRITICAL
                            limit = baseline.msg_rate * 1.0
                        log.info(
                            "состояние %s -> %s, score=%d, лимит=%.1f msg/s",
                            prev_state, state, hits, limit,
                        )
                        await apply_limit(client, limit)
                        prev_state = state
            await asyncio.sleep(EVAL_INTERVAL_S)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(main())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="policy-controller", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}
