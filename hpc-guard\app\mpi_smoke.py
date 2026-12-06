"""Минимальная проверка транспорта MPI: кольцевой обмен без зонда."""
import os
import time

from mpi4py import MPI

MODE = os.environ.get("SMOKE_MODE", "blocking")   # blocking | timeout
DURATION_S = float(os.environ.get("SMOKE_S", "10"))
TAG = 7

comm = MPI.COMM_WORLD
rank, size = comm.rank, comm.size
dest, src = (rank + 1) % size, (rank - 1) % size
payload = bytes(1024)
deadline = time.monotonic() + DURATION_S
sent = 0
lost = 0

while time.monotonic() < deadline:
    req = comm.irecv(source=src, tag=TAG)
    comm.send(payload, dest=dest, tag=TAG)
    if MODE == "blocking":
        req.wait()
    else:
        end = time.monotonic() + 0.5
        matched = False
        while time.monotonic() < end:
            if req.test():
                matched = True
                break
            time.sleep(0.0005)
        if not matched:
            req.cancel()
            lost += 1
    sent += 1

print("rank %d: отправлено %d, не дождались %d" % (rank, sent, lost), flush=True)
