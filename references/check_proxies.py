import asyncio
import json
import time
import requests
import signal
import sys
import queue
import threading
import re
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from rich.console import Console
from rich.table import Table
from rich.live import Live
from rich.panel import Panel
from rich import box
from rich.layout import Layout
from rich.progress import Progress, BarColumn, TextColumn

# Local imports
try:
    from database import DatabaseManager
except ImportError:
    import sqlite3
    class DatabaseManager:
        def __init__(self, db_path="gofile_discovery.db"):
            self.db_path = db_path
            self.lock = threading.Lock()
            self.init_db()
        def init_db(self):
            with self.lock:
                conn = sqlite3.connect(self.db_path)
                cursor = conn.cursor()
                cursor.execute('''CREATE TABLE IF NOT EXISTS proxy_list (proxy_url TEXT PRIMARY KEY, latency REAL, status TEXT, protocol TEXT, country TEXT, uptime REAL, last_checked DATETIME)''')
                cursor.execute('''CREATE TABLE IF NOT EXISTS proxy_sessions (proxy_url TEXT PRIMARY KEY, token TEXT, x_website_token TEXT, account_id TEXT, root_folder TEXT, created_at DATETIME, last_used DATETIME)''')
                conn.commit()
                conn.close()
        def save_proxy(self, data):
            with self.lock:
                conn = sqlite3.connect(self.db_path)
                cursor = conn.cursor()
                cursor.execute('INSERT OR REPLACE INTO proxy_list VALUES (?,?,?,?,?,?,?)', 
                    (data['url'], data.get('latency'), data.get('status'), data.get('protocol'), data.get('country'), 0, time.strftime('%Y-%m-%dT%H:%M:%S')))
                conn.commit()
                conn.close()
        def get_all_proxies(self):
            with self.lock:
                conn = sqlite3.connect(self.db_path)
                cursor = conn.cursor()
                cursor.execute("SELECT proxy_url FROM proxy_list")
                res = {row[0] for row in cursor.fetchall()}
                conn.close()
                return res
        def get_session(self, proxy_url):
            with self.lock:
                try:
                    conn = sqlite3.connect(self.db_path)
                    cursor = conn.cursor()
                    cursor.execute("SELECT token FROM proxy_sessions WHERE proxy_url = ?", (proxy_url,))
                    row = cursor.fetchone()
                    conn.close()
                    return row
                except Exception:
                    return None
        def save_session(self, proxy_url, session_data):
            with self.lock:
                try:
                    conn = sqlite3.connect(self.db_path)
                    cursor = conn.cursor()
                    cursor.execute('''INSERT OR REPLACE INTO proxy_sessions (proxy_url, token, x_website_token, account_id, root_folder, created_at, last_used) VALUES (?, ?, ?, ?, ?, ?, ?)''', 
                        (proxy_url, session_data.get('token'), session_data.get('wt'), session_data.get('account_id'), session_data.get('root_folder'), datetime.now().isoformat(), datetime.now().isoformat()))
                    conn.commit()
                    conn.close()
                except Exception:
                    pass

class ProxyChecker:
    def __init__(self, proxy_file="proxies.txt", max_workers=50, timeout=10):
        self.proxy_file = proxy_file
        self.max_workers = max_workers
        self.timeout = timeout
        self.max_ports_per_ip_protocol = 10
        self.db = DatabaseManager()
        self.queue = queue.Queue()
        
        # Load known proxies from DB to avoid duplicate checks in this run
        print("Loading known proxies from DB...")
        self.seen_proxies = self.db.get_all_proxies()
        print(f"Loaded {len(self.seen_proxies)} proxies from DB history.")
        
        self.results = {
            "total": 0,
            "checked": 0,
            "active": 0,
            "failed": 0,
            "avg_latency": 0.0,
            "sessions_generated": 0,
            "sessions_failed": 0,
            "sessions_existing": 0
        }
        self.worker_status = {i: {"proxy": "-", "status": "Idle"} for i in range(max_workers)}
        self.stop_event = False
        self.fetcher_active = False 
        self.selection_lock = threading.Lock()
        self.queued_ports_per_ip_protocol = {}
        self.successful_ip_protocol = set()

        # Shared HTTP session for source fetching with retries.
        self.http = requests.Session()
        retry = Retry(
            total=3,
            connect=3,
            read=3,
            status=3,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=100, pool_maxsize=100)
        self.http.mount("http://", adapter)
        self.http.mount("https://", adapter)
        self.http.headers.update({
            "User-Agent": "Mozilla/5.0 (compatible; ProxyChecker/1.0)",
            "Accept": "text/plain,application/json,*/*",
        })
        
        # Load local file first
        self.load_local_proxies()

    def _fetch_url(self, url, timeout=30, params=None):
        return self.http.get(url, params=params, timeout=timeout)

    def _fetch_source_text(self, source):
        last_error = "unknown"
        for url in source["urls"]:
            if self.stop_event:
                return None, "stopped", None
            try:
                resp = self._fetch_url(url, timeout=30)
                if resp.status_code == 200 and resp.text.strip():
                    return resp.text, None, url
                last_error = f"HTTP {resp.status_code}"
            except requests.RequestException as e:
                last_error = str(e)
        return None, last_error, None

    def _normalize_protocol(self, protocol, default_protocol="http"):
        p = str(protocol or "").strip().lower()
        if p == "socks5h":
            return "socks5"
        if p in {"http", "https", "socks4", "socks5"}:
            return p
        return default_protocol

    def _is_ipv4(self, host):
        parts = host.split(".")
        if len(parts) != 4:
            return False
        for part in parts:
            if not part.isdigit():
                return False
            n = int(part)
            if n < 0 or n > 255:
                return False
        return True

    def _parse_proxy_token(self, token, default_protocol="http"):
        if not token:
            return None

        token = token.strip().strip("\"'").strip("[](){}<>")
        if not token or token.startswith("#"):
            return None
        token = token.split("#", 1)[0].strip().rstrip(",;")
        if not token:
            return None

        protocol = default_protocol
        address = token
        if "://" in token:
            proto, address = token.split("://", 1)
            protocol = self._normalize_protocol(proto, default_protocol)

        for sep in ("/", "?", "#"):
            if sep in address:
                address = address.split(sep, 1)[0]

        if ":" not in address:
            return None

        host, port = address.rsplit(":", 1)
        host = host.strip().strip("[]")
        port = port.strip()

        if not self._is_ipv4(host):
            return None
        if not port.isdigit():
            return None
        port_num = int(port)
        if port_num < 1 or port_num > 65535:
            return None

        return host, str(port_num), protocol

    def _iter_proxies_from_text(self, text, default_protocol="http"):
        # Handles line-separated, whitespace-separated, and comma/semicolon-separated raw lists.
        for token in re.split(r"[\s,;]+", text):
            parsed = self._parse_proxy_token(token, default_protocol=default_protocol)
            if parsed:
                yield parsed

    def add_proxy_to_queue(self, ip, port, protocol='http', country='Unknown'):
        if not ip or not port: return
        
        # Handle cases where input might contain unexpected chars
        ip = str(ip).strip()
        port = str(port).strip()
        protocol = self._normalize_protocol(protocol, "http")
            
        url = f"{protocol}://{ip}:{port}"
        ip_key = (protocol, ip)
        
        with self.selection_lock:
            # If this IP+protocol already yielded an active proxy, skip the rest.
            if ip_key in self.successful_ip_protocol:
                return

            # Cap noisy sources that fan out many ports for one IP.
            queued_count = self.queued_ports_per_ip_protocol.get(ip_key, 0)
            if queued_count >= self.max_ports_per_ip_protocol:
                return

            # Check if we already know this proxy (success OR fail in DB)
            if url in self.seen_proxies:
                return
            
            self.seen_proxies.add(url)
            self.queued_ports_per_ip_protocol[ip_key] = queued_count + 1
        
        item = {
            "url": url,
            "protocol": protocol,
            "country": country,
            "ip": ip,
            "port": port
        }
        self.queue.put(item)
        self.results["total"] += 1

    def load_local_proxies(self):
        try:
            with open(self.proxy_file, 'r') as f:
                data = json.load(f)
                raw_proxies = data.get('proxies', [])
                for p in raw_proxies:
                    proto = p.get('protocol', 'http')
                    if isinstance(proto, list):
                        if 'socks5' in proto: proto = 'socks5'
                        elif 'socks4' in proto: proto = 'socks4'
                        elif 'https' in proto: proto = 'https'
                        else: proto = 'http'
                    
                    self.add_proxy_to_queue(p.get('ip'), p.get('port'), proto, p.get('country'))
        except Exception:
            pass

    def fetch_online_proxies(self):
        base_url = "https://proxylist.geonode.com/api/proxy-list"
        
        for page in range(1, 16):
            if self.stop_event: break
            try:
                params = {
                    "limit": "500",
                    "page": str(page),
                    "sort_by": "lastChecked",
                    "sort_type": "desc"
                }
                resp = self._fetch_url(base_url, params=params, timeout=30)
                if resp.status_code == 200:
                    data = resp.json().get('data', [])
                    for item in data:
                        protocols = item.get('protocols', [])
                        protocol = 'http'
                        if 'socks5' in protocols: protocol = 'socks5'
                        elif 'socks4' in protocols: protocol = 'socks4'
                        elif 'https' in protocols: protocol = 'https'
                        
                        self.add_proxy_to_queue(
                            item.get('ip'), 
                            item.get('port'), 
                            protocol, 
                            item.get('country')
                        )
                time.sleep(1) 
            except Exception as e:
                pass

    def fetch_github_proxies(self):
        # List of sources: (URLs, Type)
        # Type 'mixed': Line format is protocol://ip:port
        # Type 'socks5'/'socks4'/'http': Line format is ip:port
        sources = [
            {
                "name": "iplocate-mixed",
                "type": "mixed",
                "urls": [
                    "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/all-proxies.txt",
                    "https://raw.githubusercontent.com/iplocate/free-proxy-list/refs/heads/main/all-proxies.txt",
                    "https://cdn.jsdelivr.net/gh/iplocate/free-proxy-list@main/all-proxies.txt",
                ],
            },
            {
                "name": "speedx-socks5",
                "type": "socks5",
                "urls": [
                    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt",
                    "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/socks5.txt",
                ],
            },
            {
                "name": "speedx-socks4",
                "type": "socks4",
                "urls": [
                    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt",
                    "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/socks4.txt",
                ],
            },
            {
                "name": "speedx-http",
                "type": "http",
                "urls": [
                    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt",
                    "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/http.txt",
                ],
            },
            {
                "name": "monosans-http",
                "type": "http",
                "urls": [
                    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
                    "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/http.txt",
                ],
            },
            {
                "name": "monosans-socks4",
                "type": "socks4",
                "urls": [
                    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt",
                    "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/socks4.txt",
                ],
            },
            {
                "name": "monosans-socks5",
                "type": "socks5",
                "urls": [
                    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt",
                    "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/socks5.txt",
                ],
            },
            {
                "name": "hookzof-socks5",
                "type": "socks5",
                "urls": [
                    "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
                    "https://cdn.jsdelivr.net/gh/hookzof/socks5_list@master/proxy.txt",
                ],
            },
        ]

        for source in sources:
            if self.stop_event: break
            before = self.results["total"]
            try:
                text, err, used_url = self._fetch_source_text(source)
                if not text:
                    print(f"[source-fail] {source['name']} ({err})")
                    continue

                default_protocol = "http" if source["type"] == "mixed" else source["type"]
                for ip, port, protocol in self._iter_proxies_from_text(text, default_protocol=default_protocol):
                    self.add_proxy_to_queue(ip, port, protocol, 'Unknown')

                added = self.results["total"] - before
                print(f"[source-ok] {source['name']} +{added} via {used_url}")
            except Exception as e:
                print(f"[source-error] {source['name']} ({e})")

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
            # Short timeout to fail fast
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

    def worker_loop(self, worker_id):
        while not self.stop_event:
            try:
                proxy_data = self.queue.get(timeout=1)
            except queue.Empty:
                self.worker_status[worker_id] = {"proxy": "-", "status": "[dim]Idle[/]"}
                if not self.fetcher_active and self.queue.empty():
                    break
                continue

            proxy_url = proxy_data['url']
            ip_key = (proxy_data['protocol'], proxy_data['ip'])
            with self.selection_lock:
                if ip_key in self.successful_ip_protocol:
                    self.worker_status[worker_id] = {"proxy": proxy_url, "status": "[dim]Skipped (IP already active)[/]"}
                    self.results["checked"] += 1
                    self.queue.task_done()
                    continue

            self.worker_status[worker_id] = {"proxy": proxy_url, "status": "[yellow]Checking...[/]"}
            
            start_time = time.time()
            try:
                target_url = "https://example.com"
                proxies = {"http": proxy_url, "https": proxy_url}
                
                response = requests.get(target_url, proxies=proxies, timeout=self.timeout, verify=False)
                latency = time.time() - start_time
                
                if response.status_code == 200:
                    status = "active"
                    self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[green]Active ({latency:.2f}s)[/]"}
                    self.results["active"] += 1
                    with self.selection_lock:
                        self.successful_ip_protocol.add(ip_key)
                    n = self.results["active"]
                    old_avg = self.results["avg_latency"]
                    self.results["avg_latency"] = ((old_avg * (n-1)) + latency) / n
                    
                    # --- SESSION GENERATION LOGIC ---
                    try:
                        # Check existence
                        existing_session = self.db.get_session(proxy_url)
                        if existing_session:
                            self.results["sessions_existing"] += 1
                            self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[green]Active & Session Ok[/]"}
                        else:
                            self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[yellow]Generating Session...[/]"}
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
                                    self.results["sessions_generated"] += 1
                                    self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[bold green]Session Generated![/]"}
                                else:
                                    self.results["sessions_failed"] += 1
                                    self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[green]Active[/] [red](Session WT Fail)[/]"}
                            else:
                                self.results["sessions_failed"] += 1
                                self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[green]Active[/] [red](Session Acc Fail)[/]"}
                    except Exception as e:
                         pass
                    # --------------------------------

                else:
                    status = f"HTTP {response.status_code}"
                    self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[red]{status}[/]"}
                    self.results["failed"] += 1
                    latency = 0
                
                # Save to DB (Success OR Fail)
                db_data = {
                    "url": proxy_url, 
                    "latency": latency, 
                    "status": status, 
                    "protocol": proxy_data['protocol'], 
                    "country": proxy_data['country']
                }
                self.db.save_proxy(db_data)
                    
            except Exception as e:
                err_msg = str(e)
                if "ConnectTimeout" in err_msg: err_msg = "Timeout"
                elif "ProxyError" in err_msg: err_msg = "Proxy Error"
                elif "ConnectionRefused" in err_msg: err_msg = "Refused"
                elif "SSLError" in err_msg: err_msg = "SSL Error"
                else: err_msg = type(e).__name__
                
                self.worker_status[worker_id] = {"proxy": proxy_url, "status": f"[red]{err_msg}[/]"}
                self.results["failed"] += 1
                
                # Save Failure to DB
                db_data = {
                    "url": proxy_url, 
                    "latency": 0, 
                    "status": "failed", # Generic fail status or specific error could be logged
                    "protocol": proxy_data['protocol'], 
                    "country": proxy_data['country']
                }
                try:
                    self.db.save_proxy(db_data)
                except Exception:
                    pass
            
            self.results["checked"] += 1
            self.queue.task_done()
            time.sleep(0.1)

    def generate_dashboard(self):
        layout = Layout()
        layout.split_column(
            Layout(name="header", size=5),
            Layout(name="body"),
            Layout(name="footer", size=3)
        )
        
        # Stats Table
        stats_grid = Table.grid(expand=True)
        stats_grid.add_column(justify="center", ratio=1)
        stats_grid.add_column(justify="center", ratio=1)
        stats_grid.add_column(justify="center", ratio=1)
        stats_grid.add_column(justify="center", ratio=1)

        progress = (self.results["checked"] / self.results["total"] * 100) if self.results["total"] > 0 else 0
        
        stats_grid.add_row(
            f"Total Queued: [bold]{self.results['total']}[/]",
            f"Checked: [bold yellow]{self.results['checked']}[/] ({progress:.1f}%)",
            f"Active: [bold green]{self.results['active']}[/]",
            f"Failed: [bold red]{self.results['failed']}[/]"
        )
        stats_grid.add_row(
            f"Avg Latency: [bold cyan]{self.results['avg_latency']:.2f}s[/]",
            f"Sessions: [bold green]{self.results['sessions_generated']}[/] (Exist: {self.results['sessions_existing']})",
            f"Sess Fail: [bold red]{self.results['sessions_failed']}[/]",
            f"Fetcher: {'[green]Running[/]' if self.fetcher_active else '[dim]Done[/]'}"
        )
        
        layout["header"].update(Panel(stats_grid, title="Proxy Checker & Session Generator", border_style="blue"))

        # Worker Status
        worker_table = Table(box=box.SIMPLE, expand=True, show_header=True, header_style="bold magenta")
        worker_table.add_column("ID", justify="right", style="cyan", width=4)
        worker_table.add_column("Current Proxy", style="white")
        worker_table.add_column("Status", justify="left")
        
        limit = 25
        for i in range(min(self.max_workers, limit)):
            status = self.worker_status[i]
            worker_table.add_row(f"{i+1}", status['proxy'], status['status'])
            
        if self.max_workers > limit:
            worker_table.add_row("...", f"+ {self.max_workers - limit} more threads", "...")

        layout["body"].update(Panel(worker_table, title=f"Worker Threads ({self.max_workers})"))
        
        # Footer
        layout["footer"].update(Panel(f"Queue Size: {self.queue.qsize()} | Press Ctrl+C to stop", style="dim"))
        
        return layout

    def run(self):
        console = Console()
        console.clear()
        
        def signal_handler(sig, frame):
            self.stop_event = True
            console.print("[yellow]Stopping...[/]")
            
        signal.signal(signal.SIGINT, signal_handler)

        self.fetcher_active = True
        
        # Start both fetchers
        fetcher1 = threading.Thread(target=self.fetch_online_proxies, daemon=True)
        fetcher2 = threading.Thread(target=self.fetch_github_proxies, daemon=True)
        fetcher1.start()
        fetcher2.start()

        def monitor_fetchers():
            fetcher1.join()
            fetcher2.join()
            self.fetcher_active = False

        threading.Thread(target=monitor_fetchers, daemon=True).start()

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = [executor.submit(self.worker_loop, i) for i in range(self.max_workers)]
            
            with Live(self.generate_dashboard(), refresh_per_second=4, console=console) as live:
                while not self.stop_event:
                    if not self.fetcher_active and self.queue.empty() and all(f.done() for f in futures):
                        break
                    live.update(self.generate_dashboard())
                    time.sleep(0.2)
            
            if not self.stop_event:
                for f in futures:
                    if not f.done(): f.result()

        console.print(f"\n[bold green]Scan Complete![/] Active Proxies: {self.results['active']}, Sessions Generated: {self.results['sessions_generated']}")

if __name__ == "__main__":
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    
    checker = ProxyChecker(max_workers=50)
    checker.run()
