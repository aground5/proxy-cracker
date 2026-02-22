import threading
import time
import random
import string
import requests
import json
from concurrent.futures import ThreadPoolExecutor
from database import DatabaseManager
from proxy_manager import ProxyManager
import queue

class ScannerCore:
    def __init__(self, max_workers=20):
        self.max_workers = max_workers
        self.db = DatabaseManager()
        self.pm = ProxyManager()
        
        self.stop_event = threading.Event()
        self.stop_event.set()
        self.backoff_until = 0.0
        self.backoff_lock = threading.Lock()

        self.total_scanned_session = 0
        self.total_found_session = 0
        self.start_time = time.time()
        
        # Memory-based ID management
        self.scanned_ids = self.db.get_all_scanned_ids()
        self.id_queue = queue.Queue(maxsize=10000)
        self.id_lock = threading.Lock()
        
        self.worker_states = {i: {"id": "-", "status": "Idle", "proxy": "-"} for i in range(max_workers)}
        
        self.api_base_url = "https://api.gofile.io/contents"

    @property
    def is_running(self):
        return not self.stop_event.is_set()

    def id_producer_loop(self):
        """Thread that generates unique IDs and puts them into the queue"""
        characters = string.ascii_letters + string.digits
        while not self.stop_event.is_set():
            if self.id_queue.full():
                time.sleep(0.1)
                continue
            
            # Generate 6-digit ID
            new_id = ''.join(random.choice(characters) for _ in range(6))
            
            with self.id_lock:
                if new_id not in self.scanned_ids:
                    self.id_queue.put(new_id)
                    # Optimistically add to set to prevent other producers/threads from picking it
                    self.scanned_ids.add(new_id)

    def get_next_id(self):
        try:
            return self.id_queue.get(timeout=1)
        except queue.Empty:
            return None

    def check_backoff(self):
        with self.backoff_lock:
            wait = self.backoff_until - time.time()
            return wait if wait > 0 else 0

    def trigger_backoff(self, duration=60):
        with self.backoff_lock:
            new_backoff = time.time() + duration
            if new_backoff > self.backoff_until:
                self.backoff_until = new_backoff

    def update_worker(self, idx, status, content_id="-", proxy="-"):
        self.worker_states[idx] = {
            "id": content_id, 
            "status": status,
            "proxy": proxy
        }

    def worker_loop(self, idx):
        # No initial stagger for max performance
        
        while not self.stop_event.is_set():
            # Check Global Backoff
            wait = self.check_backoff()
            if wait > 0:
                self.update_worker(idx, f"Global Rate Limit {wait:.0f}s")
                time.sleep(1)
                continue

            # 1. Get ID from Producer Queue
            content_id = self.get_next_id()
            if not content_id: continue

            # 2. Get Proxy with Session
            proxy = None
            headers = None
            
            # Simple retry loop for session
            retry_count = 0
            while not proxy and not self.stop_event.is_set():
                proxy, headers = self.pm.get_proxy_with_session()
                if not proxy:
                    self.update_worker(idx, "No Session Avail", content_id, "-")
                    time.sleep(2)
                    retry_count += 1
                    if retry_count > 5:
                        break
            
            if not proxy: continue

            proxies_arg = {"http": proxy, "https": proxy}
            proxy_display = proxy.split("//")[-1]

            self.update_worker(idx, "Requesting", content_id, proxy_display)
            
            response = None
            try:
                url = f"{self.api_base_url}/{content_id}"
                params = {'page': '1', 'pageSize': '1'}
                
                # Request
                response = requests.get(
                    url, 
                    params=params, 
                    headers=headers, # Use session headers
                    proxies=proxies_arg, 
                    timeout=10,
                    verify=False
                )
            except (requests.exceptions.ProxyError, requests.exceptions.ConnectTimeout, 
                    requests.exceptions.ReadTimeout, requests.exceptions.SSLError, 
                    requests.exceptions.ConnectionError):
                # Explicit Proxy/Network Failure
                self.update_worker(idx, "Proxy/Net Error", content_id, proxy_display)
                if proxy: self.pm.report_error(proxy)
                # Reduced sleep
                # time.sleep(0.1) 
                # Actually, effectively zero sleep is best if user claims round robin is fast
                continue
            except Exception as e:
                # Unknown error during request
                self.update_worker(idx, "Error", content_id, proxy_display)
                if proxy: self.pm.report_error(proxy)
                continue

            # Handle Response Codes
            code = response.status_code

            if code in [403, 407]:
                self.update_worker(idx, f"Blocked ({code})", content_id, proxy_display)
                if proxy: self.pm.report_error(proxy)
                continue
            
            if code == 429:
                if proxy:
                    self.pm.report_rate_limit(proxy, cooldown=60)
                self.update_worker(idx, "429 Rate Limit", content_id, proxy_display)
                continue

            # Parse Response
            status_str = "unknown"
            data = {}
            try:
                data = response.json()
                status_api = data.get("status")
                
                if status_api == "error-rateLimit":
                    if proxy:
                        self.pm.report_rate_limit(proxy, cooldown=60)
                    self.update_worker(idx, "API Rate Limit", content_id, proxy_display)
                    continue
                    
                if status_api == "ok":
                    status_str = "success"
                    self.total_found_session += 1
                    if proxy: self.pm.report_success(proxy)
                elif status_api == "error-notFound":
                    status_str = "not_found"
                    if proxy: self.pm.report_success(proxy)
                else:
                    status_str = status_api or "error"
                    if proxy: self.pm.report_success(proxy)

            except json.JSONDecodeError:
                status_str = "parse_error"
                self.update_worker(idx, "Parse Err (Block?)", content_id, proxy_display)
                if proxy: self.pm.report_error(proxy)
                continue
            except Exception:
                status_str = "proc_error"
                continue

            # Save Result
            try:
                self.db.log_result(content_id, status_str, code, data)
                self.total_scanned_session += 1
                self.update_worker(idx, f"Done: {status_str}", content_id, proxy_display)
            except Exception as e:
                print(f"DB Error: {e}")

            # No throttle sleep here, loop immediately
            # time.sleep(random.uniform(0.5, 1.5))

    def start(self):
        self.stop_event.clear()
        self.start_time = time.time()
        
        # Start ID Producer
        self.producer_thread = threading.Thread(target=self.id_producer_loop, daemon=True)
        self.producer_thread.start()
        
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        for i in range(self.max_workers):
            self.executor.submit(self.worker_loop, i)
        print("Scanner started with memory-based ID production.")

    def stop(self):
        self.stop_event.set()
        if hasattr(self, 'executor'):
            self.executor.shutdown(wait=False)
        print("Scanner stopped.")

    def get_aggregated_stats(self):
        db_total, db_found = self.db.get_stats()
        
        elapsed = time.time() - self.start_time
        rps = self.total_scanned_session / elapsed if elapsed > 0 else 0
        
        return {
            "session_scanned": self.total_scanned_session,
            "session_found": self.total_found_session,
            "total_scanned": db_total,
            "total_found": db_found,
            "rps": rps,
            "workers": self.worker_states,
            "backoff": self.check_backoff()
        }
