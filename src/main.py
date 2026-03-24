import asyncio
import time
import random
import requests
from bs4 import BeautifulSoup

class DistributedWebCrawler:
    def __init__(self, num_workers, max_depth):
        self.num_workers = num_workers
        self.max_depth = max_depth
        self.queue = asyncio.Queue()
        self.visited = set()
        self.results = []

    async def crawl(self, url, depth=0):
        if url in self.visited or depth > self.max_depth:
            return

        self.visited.add(url)
        print(f'Crawling: {url} (Depth: {depth})')

        try:
            response = requests.get(url)
            soup = BeautifulSoup(response.content, 'html.parser')
            self.results.append((url, soup.title.string))

            for link in soup.find_all('a'):
                href = link.get('href')
                if href and href.startswith('http'):
                    await self.queue.put((href, depth + 1))
        except:
            pass

    async def worker(self):
        while True:
            url, depth = await self.queue.get()
            await self.crawl(url, depth)
            self.queue.task_done()

    async def run(self, start_url):
        await self.queue.put((start_url, 0))

        workers = [asyncio.create_task(self.worker()) for _ in range(self.num_workers)]
        await self.queue.join()

        for worker in workers:
            worker.cancel()

        await asyncio.gather(*workers, return_exceptions=True)
        return self.results

if __name__ == '__main__':
    crawler = DistributedWebCrawler(num_workers=10, max_depth=3)
    results = asyncio.run(crawler.run('https://www.example.com'))
    for url, title in results:
        print(f'URL: {url}, Title: {title}')