"""Тестовая MPI-нагрузка для экспериментальной проверки прототипа.
Кольцевой обмен между рангами в трёх фазах:
  1) ровный поток с темпом PACE_HZ сообщений в секунду на ранг;
  2) фаза перегрузки (только BENCH_MODE=burst): снятие пейсинга и
     накопление очереди незавершённых isend до MAX_PENDING;
  3) повторный ровный поток.
В режиме BENCH_MODE=normal фаза перегрузки отключена: ровный поток
идёт всю длительность DURATION_S.
Параметры задаются переменными окружения:
  BENCH_MODE  - normal | burst (по умолчанию normal);
  DURATION_S  - общая длительность, с (по умолчанию 150);
  PACE_HZ     - темп в ровных фазах, сообщ./с на ранг; 0 - без пейсинга;
  MSG_BYTES   - размер сообщения, байт (по умолчанию 1024);
  MAX_PENDING - предел очереди незавершённых отправок в фазе перегрузки.
Обмен идёт через буферы MPI (Irecv/Isend), без pickle: на высоких
интенсивностях pickle-путь mpi4py повреждает кучу.
Перед экспериментом пересобери образ и сверь параметры в строке старта:
    docker compose build bench && docker compose rm -sf bench
"""
import os
import sys
import threading
import time

# В контейнере пакет лежит в /opt, в репозитории - рядом с каталогом app.
_HERE = os.path.dirname(os.path.abspath(__file__))
for _candidate in ("/opt", os.path.dirname(_HERE)):
    if _candidate not in sys.path:
        sys.path.insert(0, _candidate)

from mpi4py import MPI

from mpi_probe.probe import Probe

MODE = os.environ.get("BENCH_MODE", "normal")
DURATION_S = float(os.environ.get("DURATION_S", "150"))
PACE_HZ = float(os.environ.get("PACE_HZ", "2000"))
MSG_BYTES = int(os.environ.get("MSG_BYTES", "1024"))
MAX_PENDING = int(os.environ.get("MAX_PENDING", "80"))

TAG = 7
RECV_TIMEOUT_S = 0.2
SEND_TIMEOUT_S = 0.2    # ожидание завершения isend
BARRIER_TIMEOUT_S = 30.0  # ожидание барьера между фазами
MAX_MISSES = 3            # сколько подряд неудач считать остановкой обмена


def _wait_recv(req, timeout):
    """Ожидание буферного Irecv; по тайм-ауту запрос отменяется."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if req.Test():
            return True
        time.sleep(0.0005)
    try:
        req.Cancel()
    except Exception:
        pass
    return False


def _barrier(comm, timeout=BARRIER_TIMEOUT_S):
    """Барьер с ограничением: не висит, если ранг уже завершился."""
    req = comm.Ibarrier()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if req.Test():
            return True
        time.sleep(0.001)
    return False


def start_watchdog(limit_s):
    """Аварийное завершение, если обмен встал: контейнер не висит бесконечно."""
    def fire():
        time.sleep(limit_s)
        print("bench: watchdog - превышено время %.0f с, аварийное завершение" % limit_s,
              flush=True)
        os._exit(1)
    threading.Thread(target=fire, daemon=True).start()


def steady_phase(comm, probe, dest, src, payload, until):
    """Ровный поток: обмен с пейсингом PACE_HZ, длительность - полный круг."""
    sent = 0
    misses = 0
    interval = 1.0 / PACE_HZ if PACE_HZ > 0 else 0.0
    next_send = time.monotonic()
    recvbuf = bytearray(len(payload))
    while time.monotonic() < until and misses < MAX_MISSES:
        ok = probe.exchange(comm, dest, src, payload, recvbuf, tag=TAG,
                            send_timeout=SEND_TIMEOUT_S,
                            recv_timeout=RECV_TIMEOUT_S)
        if not ok:
            misses += 1
            continue
        misses = 0
        sent += 1
        if interval > 0:
            next_send += interval
            delay = next_send - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_send = time.monotonic()
    return sent


def burst_phase(comm, probe, dest, src, payload, until):
    """Перегрузка: отправки без пейсинга, приём - пул неблокирующих Irecv."""
    sent = 0
    size = len(payload)
    send_reqs = []
    recv_reqs = [comm.Irecv(bytearray(size), source=src, tag=TAG)
                 for _ in range(MAX_PENDING)]
    while time.monotonic() < until:
        # прокрутка приёмов без блокировки: завершённые перевзводятся
        for i, req in enumerate(recv_reqs):
            if req.Test():
                recv_reqs[i] = comm.Irecv(bytearray(size), source=src, tag=TAG)
        send_reqs.append(probe.isend(comm, dest, payload, tag=TAG))
        sent += 1
        if len(send_reqs) >= MAX_PENDING:
            for req in send_reqs:
                probe.complete(req, timeout=SEND_TIMEOUT_S)
            send_reqs = []
    for req in send_reqs:
        probe.complete(req, timeout=SEND_TIMEOUT_S)
    # добивка приёмов с общим дедлайном на всю пачку, а не по 1 с на каждый
    deadline = time.monotonic() + 2.0
    for req in recv_reqs:
        _wait_recv(req, max(0.0, deadline - time.monotonic()))
    return sent

def main():
    comm = MPI.COMM_WORLD
    rank = comm.rank
    size = comm.size
    dest = (rank + 1) % size
    src = (rank - 1) % size

    start_watchdog(DURATION_S + 60)

    probe = Probe(rank)
    payload = bytearray(MSG_BYTES)

    if rank == 0:
        print("bench: старт, режим=%s длительность=%.0f с pace=%.0f Гц "
              "размер=%d Б max_pending=%d" % (MODE, DURATION_S, PACE_HZ,
                                              MSG_BYTES, MAX_PENDING),
              flush=True)

    comm.Barrier()
    start = time.monotonic()
    total = 0

    if MODE == "burst":
        phase = DURATION_S / 3.0
        if rank == 0:
            print("bench: фаза 1/3 - ровный поток", flush=True)
        total += steady_phase(comm, probe, dest, src, payload, start + phase)
        _barrier(comm)
        if rank == 0:
            print("bench: фаза 2/3 - перегрузка", flush=True)
        total += burst_phase(comm, probe, dest, src, payload, start + 2 * phase)
        _barrier(comm)
        if rank == 0:
            print("bench: фаза 3/3 - ровный поток", flush=True)
        total += steady_phase(comm, probe, dest, src, payload,
                              start + DURATION_S)
    else:
        if rank == 0:
            print("bench: единственная фаза - ровный поток", flush=True)
        total += steady_phase(comm, probe, dest, src, payload,
                              start + DURATION_S)

    _barrier(comm)
    elapsed = time.monotonic() - start
    rate = total / elapsed if elapsed > 0 else 0.0
    print("rank %d: %d сообщений за %.1f с, %.0f msg/s"
          % (rank, total, elapsed, rate), flush=True)

    if total == 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
