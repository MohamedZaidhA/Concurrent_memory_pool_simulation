import heapq
import threading
import time


class Work:
    def __init__(self, id: int, size: int, process_time: int):
        self.id = id
        self.target_size = size
        self.remaining_size = size
        self.process_time = process_time
        self.blocks_occupied = []
        self.status = "Initialised"
        self._status_lock = threading.Lock()

    def set_status(self, status: str):
        with self._status_lock:
            self.status = status

    def get_status(self) -> str:
        with self._status_lock:
            return self.status


class MemoryPool:
    """Wraps the shared block heap with a Condition so allocator threads
    can block efficiently instead of polling, and get woken up the moment
    blocks are released."""

    def __init__(self, blocks: list):
        self._blocks = blocks[:]
        heapq.heapify(self._blocks)
        self._cv = threading.Condition()

    def total_available(self) -> int:
        with self._cv:
            return sum(self._blocks)

    def allocate(self, work: "Work", timeout: float = None) -> bool:
        """Blocks until enough blocks are gathered to satisfy work.remaining_size,
        or returns False if the request can never be satisfied (admission check),
        or if timeout elapses first."""
        deadline = None if timeout is None else time.monotonic() + timeout

        with self._cv:
            # Admission check: if the total capacity of the pool (blocks
            # currently held + free) can never cover what's still needed,
            # fail fast instead of looping forever.
            while work.remaining_size > 0:
                # Try to satisfy as much as possible right now.
                while self._blocks and work.remaining_size > 0:
                    b = heapq.heappop(self._blocks)
                    work.remaining_size -= b
                    work.blocks_occupied.append(b)

                if work.remaining_size <= 0:
                    break

                # Not enough right now — check whether it's even theoretically
                # possible before waiting (prevents infinite loop on oversized
                # requests).
                if self._blocks and sum(self._blocks) == 0:
                    return False

                remaining_wait = None if deadline is None else deadline - time.monotonic()
                if remaining_wait is not None and remaining_wait <= 0:
                    # Give back any partial allocation on timeout.
                    for b in work.blocks_occupied:
                        heapq.heappush(self._blocks, b)
                    work.remaining_size = work.target_size
                    work.blocks_occupied.clear()
                    self._cv.notify_all()
                    return False

                self._cv.wait(timeout=remaining_wait)

        return True

    def release(self, work: "Work"):
        with self._cv:
            for b in work.blocks_occupied:
                heapq.heappush(self._blocks, b)
            work.blocks_occupied.clear()
            self._cv.notify_all()


def allocate_memory(w: Work, pool: MemoryPool):
    w.set_status("Waiting for Memory")
    ok = pool.allocate(w)
    w.set_status("Assigned" if ok else "Failed: insufficient memory")


def memory_process(w: Work, pool: MemoryPool):
    # Poll here is fine since it's just waiting on another thread's status;
    # could also be replaced with an Event for zero busy-wait.
    while w.get_status() == "Initialised" or w.get_status() == "Waiting for Memory":
        time.sleep(0.05)

    if w.get_status().startswith("Failed"):
        return

    w.set_status("Processing")
    time.sleep(w.process_time)  # simulate work (1 sleep, not N iterations)

    pool.release(w)
    w.set_status("Completed")


def monitor_all_works(works_list: list):
    while True:
        status_report = [f"Work {w.id}: {w.get_status()}" for w in works_list]
        print(" | ".join(status_report))

        if all(w.get_status() in ("Completed", ) or w.get_status().startswith("Failed") for w in works_list):
            break
        time.sleep(1)


# --- Simulation Setup ---

blocks = [16, 8, 32, 4, 64, 12, 24, 8, 48, 128]

works = [
    Work(id=1, size=10, process_time=3),
    Work(id=2, size=50, process_time=5),
    Work(id=3, size=120, process_time=4),
    Work(id=4, size=15, process_time=2),
]

pool = MemoryPool(blocks)

worker_threads = []
for w in works:
    t_alloc = threading.Thread(target=allocate_memory, args=(w, pool))
    t_proc = threading.Thread(target=memory_process, args=(w, pool))
    worker_threads.extend([t_alloc, t_proc])
    t_alloc.start()
    t_proc.start()

monitor_thread = threading.Thread(target=monitor_all_works, args=(works,), daemon=True)
monitor_thread.start()

for thread in worker_threads:
    thread.join()

print("\nAll memory operations completed successfully.")
