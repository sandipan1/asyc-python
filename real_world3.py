## asyncio.Queue approach
import asyncio
import os
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import aiofiles
import httpx
from PIL import Image


IMAGE_URLS = [
    "https://images.unsplash.com/photo-1516117172878-fd2c41f4a759?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1532009324734-20a7a5813719?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1524429656589-6633a470097c?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1530224264768-7ff8c1789d79?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1564135624576-c5c88640f235?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1541698444083-023c97d3f4b6?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1522364723953-452d3431c267?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1493976040374-85c8e12f0c0e?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1530122037265-a5f1f91d3b99?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1516972810927-80185027ca84?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1550439062-609e1531270e?w=1920&h=1080&fit=crop",
    "https://images.unsplash.com/photo-1549692520-acc6669e2f0c?w=1920&h=1080&fit=crop",
]

ORIGINAL_DIR = Path("original_images")
PROCESSED_DIR = Path("processed_images")


# ----------------------------
# CPU WORK
# ----------------------------
def process_single_image(orig_path: Path) -> Path:
    save_path = PROCESSED_DIR / orig_path.name

    with Image.open(orig_path) as img:
        data = list(img.getdata())
        width, height = img.size
        new_data = []

        for i in range(len(data)):
            r, g, b = data[i]

            total_diff = 0
            count = 0

            for dx, dy in [(1, 0), (0, 1)]:
                x = (i % width) + dx
                y = (i // width) + dy

                if x < width and y < height:
                    nr, ng, nb = data[y * width + x]
                    diff = abs(r - nr) + abs(g - ng) + abs(b - nb)
                    total_diff += diff
                    count += 1

            edge = total_diff // count if count else 0
            new_data.append((255, 255, 255) if edge > 30 else (0, 0, 0))

        out = Image.new("RGB", (width, height))
        out.putdata(new_data)
        out.save(save_path)

    return save_path


# ----------------------------
# DOWNLOAD
# ----------------------------
async def download_single_image(client, url, img_num):
    response = await client.get(url, timeout=20)
    response.raise_for_status()

    path = ORIGINAL_DIR / f"image_{img_num}.jpg"

    async with aiofiles.open(path, "wb") as f:
        async for chunk in response.aiter_bytes(8192):
            await f.write(chunk)

    return path


async def downloader_worker(
    worker_id,
    client,
    semaphore,
    queue,
    jobs,
):
    while True:
        item = await jobs.get()

        if item is None:
            jobs.task_done()
            return

        img_num, url = item

        try:
            async with semaphore:
                path = await download_single_image(client, url, img_num)
                await queue.put(path)

        finally:
            jobs.task_done() ## for every jobs.get() this needs to be called 


# ----------------------------
# CONSUMER
# ----------------------------
async def processor(queue, executor, results):
    loop = asyncio.get_running_loop()

    while True:
        path = await queue.get()

        if path is None:
            queue.task_done()
            return

        try:
            result = await loop.run_in_executor(
                executor,
                process_single_image,
                path
            )
            results.append(result)

        finally:
            queue.task_done()


# ----------------------------
# MAIN
# ----------------------------
async def main():
    ORIGINAL_DIR.mkdir(exist_ok=True)
    PROCESSED_DIR.mkdir(exist_ok=True)

    start = time.perf_counter()

    cpu_workers = os.cpu_count() or 4
    print(cpu_workers)
    download_concurrency = 6

    process_queue = asyncio.Queue(maxsize=8)
    download_queue = asyncio.Queue()
    results = []

    for i, url in enumerate(IMAGE_URLS, start=1):
        await download_queue.put((i, url))

    # sentinels for downloaders
    for _ in range(download_concurrency):
        await download_queue.put(None)

    async with httpx.AsyncClient() as client:
        semaphore = asyncio.Semaphore(download_concurrency)
        downloaders = [
                asyncio.create_task(
                    downloader_worker(i, client, semaphore, process_queue, download_queue)
                )
                for i in range(download_concurrency)
            ]
        with ProcessPoolExecutor(max_workers=cpu_workers) as executor:
            processors = [
                asyncio.create_task(
                    processor(process_queue, executor, results)
                )
                for _ in range(cpu_workers)
            ]

            await download_queue.join()

            # tell consumers no more work after they are put in the process_queue 
            for _ in range(cpu_workers):
                await process_queue.put(None)

            await process_queue.join()

            await asyncio.gather(*downloaders)
            await asyncio.gather(*processors)

    total = time.perf_counter() - start

    print(f"Processed {len(results)} images")
    print(f"Total time: {total:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())