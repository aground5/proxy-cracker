import sqlite3
import requests
import random
import string
import json
import time
import threading
import signal
import sys
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor

from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn
from rich.layout import Layout
from rich import box
from rich.console import Group
from rich.panel import Panel

class GofileScanner:
    def __init__(self, db_path="gofile_discovery.db", max_workers=10):
        self.db_path = db_path
        self.max_workers = max_workers
        self.db_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.backoff_lock = threading.Lock()
        self.backoff_until = 0.0
        
        self.api_base_url = "https://api.gofile.io/contents"
        self.headers = {
            'accept': '*/*',
            'accept-language': 'ko-KR,ko;q=0.9',
            'authorization': 'Bearer 8jRzFu6eOEA08JrhDvBfnaKD5Yj9o0La',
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
            'x-website-token': '4fd6sg89d7s6',
        }
        
        self.worker_status = {i: {"id": "-", "status": "Ready", "count": 0, "found": 0, "errors": 0} for i in range(max_workers)}
        self.total_scanned = 0
        self.total_found = 0
        self.start_time = time.time()
        
        # 6자리 Alphanumeric (a-z, A-Z, 0-9) = 62 chars
        # Total Combinations = 62^6
        self.TOTAL_COMBINATIONS = 62 ** 6  # 56,800,235,584
        
        self._init_db()

    def _init_db(self):
        with self.db_lock:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute('''
                    CREATE TABLE IF NOT EXISTS discovery_logs (
                        content_id TEXT PRIMARY KEY,
                        status TEXT,
                        response_code INTEGER,
                        data TEXT,
                        discovered_at DATETIME
                    )
                ''')
                
                # 이미 스캔한 카운트 로드 (정확한 진행률 계산 위해)
                cursor.execute("SELECT COUNT(*) FROM discovery_logs")
                self.initial_db_count = cursor.fetchone()[0]
                
                # 이미 성공한 카운트 로드 (확률 계산 위해)
                cursor.execute("SELECT COUNT(*) FROM discovery_logs WHERE status = 'success'")
                self.initial_found_count = cursor.fetchone()[0]
                
                conn.commit()

    def generate_unique_id(self):
        characters = string.ascii_letters + string.digits
        while not self.stop_event.is_set():
            new_id = ''.join(random.choice(characters) for _ in range(6))
            if not self.is_already_scanned(new_id):
                return new_id
        return None

    def is_already_scanned(self, content_id):
        with self.db_lock:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT 1 FROM discovery_logs WHERE content_id = ?", (content_id,))
                return cursor.fetchone() is not None

    def update_worker_status(self, worker_id, content_id, status_msg):
        self.worker_status[worker_id]["id"] = content_id
        self.worker_status[worker_id]["status"] = status_msg

    def trigger_backoff(self, duration=60):
        with self.backoff_lock:
            new_backoff = time.time() + duration
            if new_backoff > self.backoff_until:
                self.backoff_until = new_backoff

    def check_backoff(self, worker_id):
        while True:
            if self.stop_event.is_set(): return False
            wait_time = 0
            with self.backoff_lock:
                wait_time = self.backoff_until - time.time()
            if wait_time <= 0: return True
            self.update_worker_status(worker_id, "PAUSED", f"[red]Global Rate Limit ({wait_time:.1f}s)[/]")
            time.sleep(1)

    def scan_worker(self, worker_id):
        throttle_time = random.uniform(2.0, 5.0)
        if self.stop_event.wait(timeout=throttle_time): return

        while not self.stop_event.is_set():
            try:
                if not self.check_backoff(worker_id): break

                self.update_worker_status(worker_id, "...", "Generating ID")
                content_id = self.generate_unique_id()
                if content_id is None: break
                    
                self.worker_status[worker_id]["id"] = content_id
                self.update_worker_status(worker_id, content_id, "[cyan]Requesting...[/cyan]")
                
                params = {'page': '1', 'pageSize': '1'}
                url = f"{self.api_base_url}/{content_id}"
                
                try:
                    response = requests.get(url, params=params, headers=self.headers, timeout=10)
                    response_code = response.status_code
                    
                    status = "unknown"
                    res_json = {}
                    
                    if response_code == 429:
                        self.trigger_backoff(60)
                        self.update_worker_status(worker_id, content_id, "[bold red]RATE LIMITED (429)[/]")
                        continue

                    try:
                        res_json = response.json()
                        res_status = res_json.get("status")
                        
                        if res_status == "error-rateLimit":
                            self.trigger_backoff(60)
                            self.update_worker_status(worker_id, content_id, "[bold red]RATE LIMITED (JSON)[/]")
                            continue

                        if res_status == "ok":
                            status = "success"
                            self.worker_status[worker_id]["found"] += 1
                            self.total_found += 1
                        elif res_status == "error-notFound":
                            status = "not_found"
                        else:
                            status = res_status if res_status else "error"
                            self.worker_status[worker_id]["errors"] += 1
                    except:
                        status = "parse_error"
                        self.worker_status[worker_id]["errors"] += 1

                    self._save_result(content_id, status, response_code, res_json)
                    
                    self.worker_status[worker_id]["count"] += 1
                    self.total_scanned += 1
                    
                    color = "green" if status == "success" else "white"
                    if status == "not_found": color = "dim"
                    if status == "error": color = "red"
                    
                    result_msg = f"[{color}]{status} ({response_code})[/]"
                    self.update_worker_status(worker_id, content_id, result_msg)

                except requests.RequestException as e:
                    self.worker_status[worker_id]["status"] = f"[red]Req Error[/]"
                    self.worker_status[worker_id]["errors"] += 1
                
                sleep_duration = random.uniform(3.0, 7.0)
                steps = 10
                for i in range(steps):
                    if self.stop_event.is_set(): return
                    with self.backoff_lock:
                        if time.time() < self.backoff_until: break
                    remaining = sleep_duration * (1 - (i/steps))
                    self.update_worker_status(worker_id, content_id, f"[yellow]Throttling ({remaining:.1f}s)[/]")
                    time.sleep(sleep_duration / steps)

            except Exception as e:
                self.worker_status[worker_id]["status"] = f"[red]Err: {str(e)}[/]"
                self.worker_status[worker_id]["errors"] += 1
                if self.stop_event.wait(timeout=2): return

    def _save_result(self, content_id, status, response_code, data):
        with self.db_lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute('''
                        INSERT OR REPLACE INTO discovery_logs (content_id, status, response_code, data, discovered_at)
                        VALUES (?, ?, ?, ?, ?)
                    ''', (content_id, status, response_code, json.dumps(data), datetime.now().isoformat()))
                    conn.commit()
            except sqlite3.Error as e:
                print(f"Database error: {e}")

    def generate_dashboard(self) -> Group:
        # 1. Main Table
        backoff_msg = ""
        with self.backoff_lock:
            wait = self.backoff_until - time.time()
            if wait > 0:
                backoff_msg = f" [bold red]⚠️  RATE LIMITED: Paused for {wait:.1f}s[/]"

        table = Table(title=f"Gofile Discovery (Running: {not self.stop_event.is_set()}){backoff_msg}", box=box.ROUNDED)
        table.add_column("Worker", justify="center", style="cyan", no_wrap=True)
        table.add_column("Current ID", justify="center", style="magenta")
        table.add_column("Status", justify="left")
        table.add_column("Scanned", justify="right")
        table.add_column("Found", justify="right", style="green")
        table.add_column("Errors", justify="right", style="red")

        for i in range(self.max_workers):
            info = self.worker_status[i]
            table.add_row(
                f"#{i+1}",
                info["id"],
                info["status"],
                str(info["count"]),
                str(info["found"]),
                str(info["errors"])
            )
        
        # 2. Statistics Panel
        elapsed = time.time() - self.start_time
        current_scanned = self.total_scanned
        db_total_scanned = self.initial_db_count + current_scanned
        db_total_found = self.initial_found_count + self.total_found
        
        # 속도 계산 (req/sec) - 최근 0으로 나누기 방지
        rate_per_sec = current_scanned / elapsed if elapsed > 0 else 0
        rate_per_hour = rate_per_sec * 3600
        rate_per_day = rate_per_hour * 24
        
        # 남은 시간 계산
        remaining_items = self.TOTAL_COMBINATIONS - db_total_scanned
        eta_seconds = remaining_items / rate_per_sec if rate_per_sec > 0 else 0
        
        if eta_seconds > 0:
            eta_td = timedelta(seconds=int(eta_seconds))
            # 날짜 변환 (년/일)
            years = eta_td.days // 365
            days = eta_td.days % 365
            eta_str = f"[bold yellow]{years} years, {days} days[/]" 
            if years > 1000:
                eta_str = "[bold red]Infinite (Thousands of years)[/]"
        else:
            eta_str = "Calculating..."

        # 확률 계산
        if db_total_scanned > 0 and db_total_found > 0:
            hit_ratio = (db_total_found / db_total_scanned) * 100
            one_in_n = db_total_scanned / db_total_found
            prob_str = f"[bold green]{hit_ratio:.6f}%[/] (1 in {one_in_n:,.0f})"
        elif db_total_scanned > 0:
            prob_str = f"[dim]0.000000% (No hits yet in {db_total_scanned:,} scans)[/dim]"
        else:
            prob_str = "Calculating..."

        stats_table = Table.grid(expand=True)
        stats_table.add_column(justify="left")
        stats_table.add_column(justify="right")
        
        stats_table.add_row(f"Total Combinations:", f"[bold cyan]{self.TOTAL_COMBINATIONS:,}[/]")
        stats_table.add_row(f"Total Scanned (History):", f"[bold blue]{db_total_scanned:,}[/]")
        stats_table.add_row(f"Total Found (History):", f"[bold green]{db_total_found:,}[/]")
        stats_table.add_row(f"Current Speed:", f"[bold white]{rate_per_sec:.2f} req/s ({rate_per_day:,.0f}/day)[/]")
        stats_table.add_row(f"Hit Probability:", prob_str)
        stats_table.add_row(f"Est. Completion:", eta_str)

        stats_panel = Panel(
            stats_table,
            title="Statistical Estimation",
            border_style="green" if self.total_found > 0 else "blue",
            box=box.ROUNDED
        )

        return Group(table, stats_panel)

    def stop(self):
        self.stop_event.set()

    print("\nGeneric scanner stopped gracefully.")

class ProxyManager:
    def __init__(self, file_path="proxies.txt"):
        self.proxies = []
        self.stats = {}
        self.lock = threading.Lock()
        self.load_proxies(file_path)
        self.iterator = itertools.cycle(self.proxies) if self.proxies else None

    def load_proxies(self, file_path):
        try:
            with open(file_path, 'r') as f:
                data = json.load(f)
                count = 0
                for p in data.get('proxies', []):
                    if p.get('alive'):
                        proto = p.get('protocol', 'http')
                        ip = p.get('ip')
                        port = p.get('port')
                        if not ip or not port: continue
                        
                        # Filter for http/https to avoid dependencies issues, 
                        # but user asked to use the file.
                        # requests supports http/https proxies natively.
                        # socks requires 'requests[socks]' installed.
                        # We will include all and handle errors.
                        
                        proxy_url = f"{proto}://{ip}:{port}"
                        
                        self.proxies.append(proxy_url)
                        self.stats[proxy_url] = {
                            "used": 0,
                            "errors": 0, 
                            "start_time": None
                        }
                        count += 1
            # Shuffle to ensure random start distribution
            random.shuffle(self.proxies)
            # print(f"Loaded {count} active proxies.") 
        except Exception as e:
            # print(f"Error loading proxies: {e}")
            pass

    def get_next(self):
        if not self.iterator: return None
        with self.lock:
            p = next(self.iterator)
            if self.stats[p]["start_time"] is None:
                self.stats[p]["start_time"] = time.time()
            self.stats[p]["used"] += 1
            return p

    def record_error(self, proxy):
        with self.lock:
            if proxy in self.stats:
                self.stats[proxy]["errors"] += 1

    def get_stats(self, proxy):
        with self.lock:
            s = self.stats.get(proxy)
            if not s: return 0.0
            
            start = s["start_time"]
            if start is None: return 0.0
            
            elapsed = time.time() - start
            if elapsed < 1.0: return s["used"] # First second burst
            return s["used"] / elapsed

def main():
    # 유저 요청에 따라 10으로 설정 (주의: Rate Limit 가능성 높음)
    CONCURRENT_THREADS = 20
    scanner = GofileScanner(max_workers=CONCURRENT_THREADS)
    
    def signal_handler(sig, frame):
        scanner.stop()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    console = Console()
    console.clear()

    with ThreadPoolExecutor(max_workers=CONCURRENT_THREADS) as executor:
        futures = [executor.submit(scanner.scan_worker, i) for i in range(CONCURRENT_THREADS)]
        
        with Live(scanner.generate_dashboard(), refresh_per_second=4, console=console) as live:
            while not scanner.stop_event.is_set():
                live.update(scanner.generate_dashboard())
                if scanner.stop_event.wait(timeout=0.25):
                    break
            
            live.update(Table(title="Shutting down workers...", box=box.ROUNDED))
            
    print("\nGeneric scanner stopped gracefully.")

if __name__ == "__main__":
    main()
