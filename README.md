# Concurrent Memory Pool Simulation

A multi-threaded simulation of variable-sized resource allocation from a shared pool — modeling the same pattern used by connection pools, job schedulers, and GPU memory allocators (e.g. vLLM's KV-cache manager).

> **Note:** This is a *pooled resource allocator*, not an OS-style heap allocator. It has no byte buffer, no pointer arithmetic, and no block splitting/coalescing. See [What this is *not*](#what-this-is-not) below.

---

## Overview

Multiple `Work` items each request a variable amount of "memory" (an integer size). A shared pool of discretely-sized blocks satisfies these requests using a **smallest-block-first (best-fit-ish)** strategy via a min-heap. Work items:

1. Wait for enough blocks to cover their requested size
2. "Process" for a fixed duration once fully allocated
3. Release all their blocks back to the shared pool on completion

A monitor thread reports live status across all work items until everything finishes or fails.

---

## Architecture

```mermaid
flowchart LR
    subgraph Pool["MemoryPool (shared)"]
        H["Min-Heap of Blocks<br/>[4, 8, 8, 12, 16, 24, 32, 48, 64, 128]"]
        CV["Condition Variable<br/>(wait / notify_all)"]
    end

    subgraph W1["Work 1 (size=10)"]
        A1["allocate_memory()"] --> P1["memory_process()"]
    end
    subgraph W2["Work 2 (size=50)"]
        A2["allocate_memory()"] --> P2["memory_process()"]
    end
    subgraph W3["Work 3 (size=120)"]
        A3["allocate_memory()"] --> P3["memory_process()"]
    end

    A1 -- "pool.allocate(w)" --> Pool
    A2 -- "pool.allocate(w)" --> Pool
    A3 -- "pool.allocate(w)" --> Pool

    P1 -- "pool.release(w)" --> Pool
    P2 -- "pool.release(w)" --> Pool
    P3 -- "pool.release(w)" --> Pool

    M["monitor_all_works()"] -.->|reads .status| W1
    M -.->|reads .status| W2
    M -.->|reads .status| W3
```

Each `Work` item gets **two threads**: one to allocate, one to process — decoupling "waiting for resources" from "using resources."

---

## Allocation Flow (per Work item)

```mermaid
sequenceDiagram
    participant WT as allocate_memory() thread
    participant Pool as MemoryPool
    participant PT as memory_process() thread

    WT->>Pool: allocate(work)
    activate Pool
    Pool->>Pool: acquire condition lock
    loop while remaining_size > 0
        alt blocks available
            Pool->>Pool: heappop smallest block
            Pool->>Pool: remaining_size -= block
        else pool empty & unsatisfiable
            Pool-->>WT: return False
        else not enough yet
            Pool->>Pool: cv.wait() (sleeps, releases lock)
            Note over Pool: woken by notify_all() on release
        end
    end
    Pool-->>WT: return True
    deactivate Pool
    WT->>WT: status = "Assigned"

    PT->>PT: poll status until "Assigned"
    PT->>PT: status = "Processing"
    PT->>PT: sleep(process_time)
    PT->>Pool: release(work)
    Pool->>Pool: push blocks back + notify_all()
    PT->>PT: status = "Completed"
```

---

## State Machine (`Work.status`)

```mermaid
stateDiagram-v2
    [*] --> Initialised
    Initialised --> WaitingForMemory: allocate_memory() starts
    WaitingForMemory --> Assigned: pool.allocate() succeeds
    WaitingForMemory --> Failed: admission check fails
    Assigned --> Processing: memory_process() starts
    Processing --> Completed: work finishes, blocks released
    Failed --> [*]
    Completed --> [*]
```

---

## Key Design Points

| Feature | Why it matters |
|---|---|
| **Min-heap pool** | O(log n) allocate/release; always offers the smallest block first |
| **`threading.Condition`** | Allocator threads block efficiently instead of busy-polling with `sleep()` |
| **Admission check** | A request larger than the pool can ever provide fails fast instead of hanging forever |
| **Per-`Work` status lock** | Prevents races when multiple threads read/write `status` concurrently |
| **Timeout + rollback** | A timed-out allocation returns any partially-grabbed blocks instead of leaking them |

---

## Usage

```bash
python3 memory_sim_improved.py
```

Expected output — a live status line per tick until all items finish:

```
Work 1: Processing | Work 2: Processing | Work 3: Processing | Work 4: Processing
Work 1: Processing | Work 2: Processing | Work 3: Processing | Work 4: Completed
...
All memory operations completed successfully.
```

To simulate a request that **can't** be satisfied, add a `Work` whose `size` exceeds the sum of all blocks — it will resolve to `"Failed: insufficient memory"` instead of hanging.

---

## What this is *not*

This simulation is sometimes confused with a true **OS-style heap allocator**. It deliberately does **not** implement:

- A contiguous byte buffer / address space
- Pointer arithmetic or memory addresses
- Linked-list block headers with size/status/next/prev metadata
- **First-Fit** search (it uses smallest-first via a heap, not first-fit-in-order)
- **Block splitting** on allocation (a 16-unit block satisfying a 10-unit request doesn't yield a 6-unit remainder)
- **Block coalescence** on deallocation (adjacent free blocks are never merged)

If you need code that demonstrates those specific concepts (e.g. for a systems/architecture project), that's a different implementation built around a raw buffer with block-header metadata — happy to build that as a separate project.

---

## Real-World Analogs

- **Connection pools** (HikariCP, SQLAlchemy, PgBouncer) — wait/notify on a fixed pool of connections
- **GPU memory / KV-cache schedulers** (e.g. vLLM) — variable-sized block allocation for concurrent requests
- **Job/resource schedulers** (Kubernetes, YARN, Slurm) — admission control + release-on-completion
- **Rate limiters with variable cost** — a "weighted semaphore" pattern
