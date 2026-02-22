import asyncio
import json
import time
import requests
import signal
import sys
import queue
import threading
import re
from concurrent.futures import ThreadPoolExecutor
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
from rich import box
from rich.layout import Layout
from rich.progress import Progress, BarColumn, TextColumn

try:
    from database import DatabaseManager
except ImportError:
    import sqlite3
    class DatabaseManager:
        def __init__(self, db_path="gofile_discovery.db"):
            self.db_path = db_path
            self.lock = threading.Lock()
            self.init_db()
        def init_db(self): pass
        def save_proxy(self, data): pass
        def get_all_proxies(self): return set()
        def get_active_proxies(self): return []
        def save_session(self, proxy_url, session_data): pass
        def get_proxies_without_session(self): return []

class SessionGenerator:
    def __init__(self, max_workers=20):
        self.db = DatabaseManager()
        self.max_workers = max_workers
        self.queue = queue.Queue()
        self.stop_event = False
        self.stats = {"generated": 0, "failed": 0, "queued": 0}
        self.lock = threading.Lock()

    def _create_account(self, proxy_url):
        headers = {
            'accept': '*/*',
            'accept-language': 'ko-KR,ko;q=0.9',
            'cache-control': 'no-cache',
            'origin': 'https://gofile.io',
            'pragma': 'no-cache',
            'priority': 'u=1, i',
            'referer': 'https://gofile.io/',
            'sec-ch-ua': '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"macOS"',
            'sec-fetch-dest': 'empty',
            'sec-fetch-mode': 'cors',
            'sec-fetch-site': 'same-site',
            'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36',
        }
        
        try:
            proxies = {'http': proxy_url, 'https': proxy_url}
            # Short timeout to fail fast on slow proxies
            response = requests.post('https://api.gofile.io/accounts', headers=headers, proxies=proxies, timeout=5, verify=False)
            if response.status_code == 200:
                data = response.json()
                if data.get('status') == 'ok':
                    return data['data']
            return None
        except Exception:
            return None

    def _get_website_token(self, proxy_url, account_token):
        headers = {
            'accept': '*/*',
            'accept-language': 'ko-KR,ko;q=0.9',
            'cache-control': 'no-cache',
            'pragma': 'no-cache',
            'priority': 'u=1',
            'referer': 'https://gofile.io/',
            'sec-ch-ua': '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"macOS"',
            'sec-fetch-dest': 'script',
            'sec-fetch-mode': 'no-cors',
            'sec-fetch-site': 'same-origin',
            'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36',
        }
        cookies = {'accountToken': account_token}
        
        try:
            proxies = {'http': proxy_url, 'https': proxy_url}
            response = requests.get('https://gofile.io/dist/js/config.js', headers=headers, cookies=cookies, proxies=proxies, timeout=5, verify=False)
            if response.status_code == 200:
                match = re.search(r'appdata\.wt\s*=\s*"([^"]+)"', response.text)
                if match:
                    return match.group(1)
            return None
        except Exception:
            return None

    def worker_loop(self):
        while not self.stop_event:
            try:
                proxy_url = self.queue.get(timeout=1)
            except queue.Empty:
                if self.stop_event: break
                continue

            try:
                # 1. Create Account
                account = self._create_account(proxy_url)
                if account:
                    token = account.get('token')
                    # 2. Get Website Token
                    wt = self._get_website_token(proxy_url, token)
                    
                    if wt:
                        session_data = {
                            'token': token,
                            'wt': wt,
                            'account_id': account.get('id'),
                            'root_folder': account.get('rootFolder'),
                            'created_at': time.time()
                        }
                        self.db.save_session(proxy_url, session_data)
                        with self.lock: self.stats["generated"] += 1
                    else:
                        with self.lock: self.stats["failed"] += 1
                else:
                    with self.lock: self.stats["failed"] += 1
            except Exception:
                 with self.lock: self.stats["failed"] += 1
            
            self.queue.task_done()

    def run(self):
        console = Console()
        console.clear()
        
        # Load targets
        proxies = self.db.get_proxies_without_session()
        for p in proxies:
            self.queue.put(p)
        
        self.stats["queued"] = len(proxies)
        console.print(f"[bold cyan]Found {len(proxies)} active proxies without sessions.[/]")
        
        if len(proxies) == 0:
            console.print("[green]All active proxies have sessions![/]")
            return

        def signal_handler(sig, frame):
            self.stop_event = True
            console.print("\n[yellow]Stopping...[/]")
            
        signal.signal(signal.SIGINT, signal_handler)

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            for _ in range(self.max_workers):
                executor.submit(self.worker_loop)
                
            with Live(console=console, refresh_per_second=4) as live:
                while not self.stop_event and not self.queue.empty():
                    live.update(
                        Panel(
                            f"Generate Sessions: [bold]{self.stats['generated']}[/] / {self.stats['queued']}\n"
                            f"Failed: [red]{self.stats['failed']}[/]",
                            title="Session Generator",
                            border_style="green"
                        )
                    )
                    time.sleep(0.5)
                    
        console.print(f"\n[bold green]Session Generation Complete![/] Generated: {self.stats['generated']}, Failed: {self.stats['failed']}")

if __name__ == "__main__":
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    generator = SessionGenerator(max_workers=20)
    generator.run()
