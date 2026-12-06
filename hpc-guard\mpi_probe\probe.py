"""Кооперативная инструментация MPI-приложения: измерение показателей
обмена и ограничение интенсивности отправки сообщений.

Обмен идёт через буферный интерфейс mpi4py (Send/Isend/Irecv), а не через
pickle-сериализацию: на высоких интенсивностях pickle-путь повреждает кучу
(double free) и рассыпается на UnpicklingError.

После правки образ пересобирается:
    docker compose build bench && docker compose rm -sf bench
"""
import os
import queue
import threading
import time

import requests

AGENT_SAMPLES_URL = os.environ.get("AGENT_SAMPLES_URL", "http://127.0.0.1:8080/samples")
POLICY_FILE = os.environ.get("POLICY_FILE", "/run/mpi-policy/limit")

INITIAL_RATE = float(os.environ.get("INITIAL_RATE_MSG_PER_S", "1e12"))

SAMPLE_EVERY = 16
MAX_DURATION_SAMPLES = 2048
MIN_WAIT_CAP_S = 1.0
POLL_STEP_S = 0.0005


def percentile(values, q):
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]


class RateLimiter:
    """Токен-бакет, ограничивающий интенсивность отправки сообщений."""

    def __init__(self, rate_msg_per_s=1000.0, burst=16):
        self._rate = max(0.0, rate_msg_per_s)
        self._burst = burst
        self._tokens = float(burst)
        self._updated = time.monotonic()
        self._lock = threading.Lock()

    def set_rate(self, rate_msg_per_s):
        with self._lock:
            self._rate = max(1e-6, rate_msg_per_s)

    def acquire(self):
        """Возвращает время ожидания в секундах; 0, если отправка
        может быть выполнена немедленно."""
        with self._lock:
            now = time.monotonic()
            self._tokens = min(
                self._burst, self._tokens + (now - self._updated) * self._rate
            )
            self._updated = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return 0.0
            return (1.0 - self._tokens) / self._rate


class Probe:
    """Измеритель и ограничитель отправки; обмен - на буферах MPI."""

    def __init__(self, rank, window_s=1.0):
        self.rank = rank
        self.window_s = window_s
        self.limiter = RateLimiter(rate_msg_per_s=INITIAL_RATE)
        self._sent = 0
        self._durations = []
        self._pending = 0
        self._delay = 0.0
        self._last_flush = time.monotonic()
        self._lock = threading.Lock()
        self._samples = queue.Queue(maxsize=8)
        threading.Thread(target=self._poll_policy, daemon=True).start()
        threading.Thread(target=self._post_loop, daemon=True).start()

    # --- учёт показателей -------------------------------------------------
    def _record(self, elapsed_ms, wait):
        """Учёт отправки: счётчик, задержка и выборочная длительность."""
        with self._lock:
            self._sent += 1
            self._delay += wait
            if self._sent % SAMPLE_EVERY == 0 and len(self._durations) < MAX_DURATION_SAMPLES:
                self._durations.append(elapsed_ms)

    def _pace(self):
        """Выдерживает паузу, назначенную ограничителем; возвращает её."""
        wait = self.limiter.acquire()
        if wait > 0.0:
            time.sleep(min(wait, MIN_WAIT_CAP_S))
        return wait

    # --- операции MPI на буферах -----------------------------------------
    def send(self, comm, dest, data, tag=0):
        wait = self._pace()
        start = time.perf_counter()
        comm.Send(data, dest, tag)
        self._record((time.perf_counter() - start) * 1000.0, wait)
        self._flush_if_due()

    def isend(self, comm, dest, data, tag=0):
        wait = self._pace()
        with self._lock:
            self._pending += 1
        start = time.perf_counter()
        request = comm.Isend(data, dest, tag)
        self._record((time.perf_counter() - start) * 1000.0, wait)
        self._flush_if_due()
        return request

    def _finish(self, request, timeout):
        """Завершение Isend; при тайм-ауте запрос отменяется."""
        if timeout is None:
            request.Wait()
            ok = True
        else:
            ok = False
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if request.Test():
                    ok = True
                    break
                time.sleep(POLL_STEP_S)
            if not ok:
                try:
                    request.Free()
                except Exception:
                    pass
        with self._lock:
            self._pending = max(0, self._pending - 1)
        return ok

    def complete(self, request, timeout=None):
        ok = self._finish(request, timeout)
        self._flush_if_due()
        return ok

    def exchange(self, comm, dest, src, data, recvbuf, tag=0,
                 send_timeout=1.0, recv_timeout=1.0):
        """Один шаг кольца: отправка и приём без взаимной блокировки.

        Обе операции неблокирующие, поэтому завершение фазы на одном ранге
        не подвешивает партнёра: по тайм-ауту запрос отменяется.
        """
        wait = self._pace()
        start = time.perf_counter()
        recv_req = comm.Irecv(recvbuf, source=src, tag=tag)
        with self._lock:
            self._pending += 1
        send_req = comm.Isend(data, dest, tag)
        ok_send = self._finish(send_req, send_timeout)
        ok_recv = True
        deadline = time.monotonic() + recv_timeout
        while time.monotonic() < deadline:
            if recv_req.Test():
                break
            time.sleep(POLL_STEP_S)
        else:
            ok_recv = False
            try:
                recv_req.Cancel()
            except Exception:
                pass
        self._record((time.perf_counter() - start) * 1000.0, wait)
        self._flush_if_due()
        return ok_send and ok_recv

    # --- передача выборок и опрос политики --------------------------------
    def _flush_if_due(self):
        now = time.monotonic()
        if now - self._last_flush < self.window_s:
            return
        with self._lock:
            elapsed = now - self._last_flush
            if elapsed < self.window_s:
                return
            sample = {
                "rank": self.rank,
                "msg_rate": self._sent / elapsed,
                "call_duration_ms": percentile(self._durations, 0.95),
                "pending_sends": self._pending,
                "throttle_delay_s": self._delay,
            }
            self._sent, self._durations, self._delay = 0, [], 0.0
            self._last_flush = now
        try:
            self._samples.put_nowait(sample)
        except queue.Full:
            pass  # агент не успевает: выборка пропускается, обмен не стоит

    def _post_loop(self):
        while True:
            sample = self._samples.get()
            try:
                requests.post(AGENT_SAMPLES_URL, json=sample, timeout=0.5)
            except requests.RequestException:
                pass

    def _poll_policy(self):
        while True:
            try:
                with open(POLICY_FILE, encoding="utf-8") as handle:
                    self.limiter.set_rate(float(handle.read().strip()))
            except (OSError, ValueError):
                pass
            time.sleep(2.0)
