# Async Python

This repository is a structured exploration of asynchronous programming in Python. It documents the journey from basic synchronous execution to high-performance, concurrent image processing pipelines using `asyncio`, `multiprocessing`, and `httpx`.

### Conceptual
- `generator.py`: Understanding yield, coroutines, and the foundations of async.
- `sync_time.py`: Establishing a baseline for synchronous, blocking execution.
- `async_gather.py`: Parallelizing I/O-bound tasks with `asyncio.gather`.
- `thread_process.py`: Comparing the performance of `Threading` vs `Multiprocessing`.

### Application
- `real_world1.py`: Basic async implementation of image downloading.
- `real_world2.py`: Adding `asyncio.as_completed` and basic error handling.
- `real_world3.py`: The final architecture—a fully decoupled, queue-based producer-consumer pipeline combining `asyncio` (I/O) and `Multiprocessing` (CPU).

## 🛠️ Requirements

- **Python 3.11+**
- **Libraries**:
  - `httpx`: For asynchronous HTTP requests.
  - `aiofiles`: For non-blocking file I/O.
  - `Pillow`: For image processing.

## 🏃 Running the Script

1. **Install Dependencies**:
   ```bash
   pip install httpx aiofiles Pillow
   ```

2. **Execute the Pipeline**:
   ```bash
   python async-python/real_world3.py
   ```

## Concepts
- **The Event Loop**: How Python manages non-blocking tasks.
- **Async Queues**: Coordinating work between multiple workers.
- **The Sentinel Pattern**: Using `None` to signal completion in worker loops.
- **Queue Join Logic**: Mastering the order of `.join()` calls to avoid deadlocks.
- **Bypassing the GIL**: Why image processing requires `ProcessPoolExecutor` instead of Threads.

---
*Created as part of a deep-dive into Backend Engineering and Async Patterns.*
