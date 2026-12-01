import asyncio
import aiohttp
from aiohttp import ClientTimeout
from aiohttp_retry import RetryClient, ExponentialRetry
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
import sqlite3
import time
import argparse
import sys
import os
import json
from datetime import datetime

# ===================== CONFIG =====================
class Config:
    max_depth = 3
    max_concurrency = 20
    request_timeout = 15
    user_agent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    db_file = "crawler.db"
    delay_per_host = 0.5 

# ===================== DATABASE =====================
class Database:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS pages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE,
                status_code INTEGER,
                title TEXT,
                content_length INTEGER,
                depth INTEGER,
                crawled_at TIMESTAMP
            )
        """)
        
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS scraped_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE,
                meta_description TEXT,
                headings TEXT,         
                body_text TEXT,        
                images TEXT,           
                scraped_at TIMESTAMP
            )
        """)
        
        # Brute force findings
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS env_findings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE,
                status_code INTEGER,
                content TEXT,
                found_at TIMESTAMP
            )
        """)
        self.lock = asyncio.Lock()

    async def save_page(self, url, status, title, length, depth):
        async with self.lock:
            try:
                self.conn.execute(
                    "INSERT OR IGNORE INTO pages (url, status_code, title, content_length, depth, crawled_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (url, status, title, length, depth, datetime.now().isoformat())
                )
                self.conn.commit()
            except Exception:
                pass

    async def save_scraped_data(self, url, meta_desc, headings, body_text, images):
        async with self.lock:
            try:
                self.conn.execute(
                    """INSERT OR REPLACE INTO scraped_data 
                       (url, meta_description, headings, body_text, images, scraped_at) 
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (url, meta_desc, json.dumps(headings), body_text, json.dumps(images), datetime.now().isoformat())
                )
                self.conn.commit()
            except Exception:
                pass

    async def save_env_finding(self, url, status, content):
        async with self.lock:
            try:
                self.conn.execute(
                    "INSERT OR REPLACE INTO env_findings (url, status_code, content, found_at) VALUES (?, ?, ?, ?)",
                    (url, status, content, datetime.now().isoformat())
                )
                self.conn.commit()
            except Exception:
                pass

    def close(self):
        self.conn.close()

# ===================== CRAWLER =====================
class Crawler:
    def __init__(self, start_url, db: Database, cfg: Config):
        self.start_url = start_url
        self.db = db
        self.cfg = cfg
        self.visited = set()
        self.queue = asyncio.Queue()
        self.host_locks = {}
        self.host_last_hit = {}
        self.start_domain = urlparse(start_url).netloc

    def is_valid(self, url):
        try:
            parsed = urlparse(url)
            if not parsed.scheme.startswith("http"):
                return False
            if parsed.netloc != self.start_domain:
                return False
            ignore_exts = (".pdf", ".jpg", ".png", ".gif", ".mp4", ".zip", ".exe", ".dll", ".css", ".js")
            if parsed.path.lower().endswith(ignore_exts):
                return False
            return True
        except Exception:
            return False

    async def respect_delay(self, host):
        if host not in self.host_locks:
            self.host_locks[host] = asyncio.Lock()
            self.host_last_hit[host] = 0.0

        async with self.host_locks[host]:
            now = time.monotonic()
            elapsed = now - self.host_last_hit[host]
            if elapsed < self.cfg.delay_per_host:
                await asyncio.sleep(self.cfg.delay_per_host - elapsed)
            self.host_last_hit[host] = time.monotonic()

    async def fetch(self, session: RetryClient, url: str, depth: int):
        if url in self.visited:
            return
        self.visited.add(url)
        
        host = urlparse(url).netloc
        await self.respect_delay(host)

        try:
            timeout = ClientTimeout(total=self.cfg.request_timeout)
            headers = {"User-Agent": self.cfg.user_agent}
            
            async with session.get(url, headers=headers, timeout=timeout) as resp:
                status = resp.status
                content_type = resp.headers.get("Content-Type", "").lower()
                
                if "text/html" not in content_type:
                    await self.db.save_page(url, status, "", 0, depth)
                    return
                
                html = await resp.text(errors="replace")
                soup = BeautifulSoup(html, "html.parser")
                
                title = soup.title.string.strip() if soup.title and soup.title.string else ""
                await self.db.save_page(url, status, title, len(html), depth)

                meta_desc = ""
                meta_tag = soup.find("meta", attrs={"name": "description"})
                if meta_tag and meta_tag.get("content"):
                    meta_desc = meta_tag["content"].strip()

                headings = [h.get_text(strip=True) for h in soup.find_all(["h1", "h2", "h3"]) if h.get_text(strip=True)]
                body_text = "\n".join([p.get_text(strip=True) for p in soup.find_all("p") if p.get_text(strip=True)])
                images = [{"src": urljoin(url, img.get("src")), "alt": img.get("alt", "")} for img in soup.find_all("img") if img.get("src")]

                await self.db.save_scraped_data(url, meta_desc, headings, body_text, images)

                if depth >= self.cfg.max_depth:
                    return

                for a_tag in soup.find_all("a", href=True):
                    target = urljoin(url, a_tag["href"]).split("#")[0]
                    if self.is_valid(target) and target not in self.visited:
                        await self.queue.put((target, depth + 1))
                        
        except Exception:
            pass

    async def worker(self, session, worker_id):
        while True:
            try:
                url, depth = await self.queue.get()
                await self.fetch(session, url, depth)
                self.queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception:
                self.queue.task_done()

    async def run(self):
        await self.queue.put((self.start_url, 0))
        retry_options = ExponentialRetry(attempts=3)
        
        async with RetryClient(retry_options=retry_options) as session:
            workers = [asyncio.create_task(self.worker(session, i)) for i in range(self.cfg.max_concurrency)]
            await self.queue.join()
            for w in workers: w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)


# ===================== ENV BRUTE FORCE =====================
async def check_env_file(session: RetryClient, url: str, db: Database, semaphore: asyncio.Semaphore):
    async with semaphore:
        try:
            timeout = ClientTimeout(total=10)
            headers = {"User-Agent": "Mozilla/5.0"}
            
            async with session.get(url, headers=headers, timeout=timeout, allow_redirects=False) as resp:
                if resp.status == 200:
                    content = await resp.text(errors="replace")
                    # Check if it's actually a dotenv/config file and not an HTML page
                    lower_content = content.lower()
                    if "html" not in lower_content and ("=" in lower_content or "{" in lower_content):
                        print(f"[+] FOUND: {url}")
                        await db.save_env_finding(url, resp.status, content[:5000]) # Cap at 5kb
                        return True
        except Exception:
            pass
        return False

async def brute_force_env(target_url: str, wordlist_path: str, db: Database, concurrency: int = 50):
    if not os.path.exists(wordlist_path):
        print(f"[!] Wordlist not found: {wordlist_path}")
        return

    with open(wordlist_path, "r", encoding="utf-8") as f:
        paths = [line.strip() for line in f if line.strip()]

    print(f"[*] Starting .env brute force on {target_url} with {len(paths)} paths...")
    
    semaphore = asyncio.Semaphore(concurrency)
    retry_options = ExponentialRetry(attempts=2)
    
    base_url = target_url.rstrip("/")
    
    async with RetryClient(retry_options=retry_options) as session:
        tasks = []
        for path in paths:
            full_url = f"{base_url}/{path}"
            tasks.append(check_env_file(session, full_url, db, semaphore))
        
        # Run in chunks to prevent memory blowouts if wordlist is huge
        chunk_size = 500
        for i in range(0, len(tasks), chunk_size):
            await asyncio.gather(*tasks[i:i+chunk_size])
            print(f"[*] Scanned {min(i+chunk_size, len(tasks))}/{len(tasks)} paths")
    
    print("[*] Brute force complete. Check DB for findings.")


# ===================== CLI =====================
def cli_menu():
    print("="*50)
    print(" CRAWLER + ENV BRUTEFORCER ")
    print("="*50)
    print("1. Crawl Website")
    print("2. Brute Force .env Files")
    print("3. Exit")
    print("="*50)
    
    choice = input("Select an option [1-3]: ").strip()
    
    if choice == "1":
        url = input("Enter starting URL (e.g., https://example.com): ").strip()
        if not url.startswith("http"):
            print("[!] Invalid URL scheme.")
            return
        depth = input("Enter max depth [default 3]: ").strip()
        depth = int(depth) if depth.isdigit() else 3
        out = input("Enter output DB file [default crawler.db]: ").strip()
        out = out if out else "crawler.db"
        
        cfg = Config()
        cfg.max_depth = depth
        db = Database(out)
        crawler = Crawler(url, db, cfg)
        print(f"[*] Starting crawl on {url} (Depth: {depth})")
        try:
            asyncio.run(crawler.run())
        except KeyboardInterrupt:
            print("\n[!] Crawl interrupted.")
        finally:
            db.close()
            print(f"[*] Data saved to {out}")
            
    elif choice == "2":
        url = input("Enter target URL (e.g., https://example.com): ").strip()
        if not url.startswith("http"):
            print("[!] Invalid URL scheme.")
            return
        wordlist = input("Enter path to wordlist [default env_wordlist.txt]: ").strip()
        wordlist = wordlist if wordlist else "env_wordlist.txt"
        concurrency = input("Enter concurrency [default 50]: ").strip()
        concurrency = int(concurrency) if concurrency.isdigit() else 50
        
        db = Database("crawler.db")
        try:
            asyncio.run(brute_force_env(url, wordlist, db, concurrency))
        except KeyboardInterrupt:
            print("\n[!] Brute force interrupted.")
        finally:
            db.close()
            
    elif choice == "3":
        print("[*] Exiting.")
        sys.exit(0)
    else:
        print("[!] Invalid choice.")

# ===================== MAIN =====================
if __name__ == "__main__":
    # If arguments are passed, run in headless mode (backwards compatible)
    if len(sys.argv) > 1:
        ap = argparse.ArgumentParser(description="Async Python Web Crawler with SQLite")
        ap.add_argument("-u", "--url", help="Starting URL (Crawler)")
        ap.add_argument("-b", "--brute", help="Starting URL (.env brute force)")
        ap.add_argument("-w", "--wordlist", default="env_wordlist.txt", help="Wordlist for brute force")
        ap.add_argument("-d", "--depth", type=int, default=3)
        ap.add_argument("-c", "--concurrency", type=int, default=20)
        ap.add_argument("-o", "--output", default="crawler.db")
        args = ap.parse_args()

        db = Database(args.output)
        if args.brute:
            asyncio.run(brute_force_env(args.brute, args.wordlist, db, args.concurrency))
        elif args.url:
            cfg = Config()
            cfg.max_depth = args.depth
            cfg.max_concurrency = args.concurrency
            crawler = Crawler(args.url, db, cfg)
            asyncio.run(crawler.run())
        db.close()
    else:
        # No arguments, start CLI menu
        while True:
            cli_menu()