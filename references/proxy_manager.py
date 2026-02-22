import json
import threading
import itertools
import time
import random
import requests
import re
import os

class ProxyManager:
    def __init__(self, file_path="proxies.txt", max_errors=5):
        self.rps_window_seconds = 5
        self.rate_limit_window_seconds = 60
        self.max_rps_per_proxy = 3
        self.max_requests_per_window = self.max_rps_per_proxy * self.rps_window_seconds
        self.rate_limit_cooldown_seconds = 60
        self.quarantine_seconds = 30
        self.session_pool_refresh_seconds = 2
        self.session_pool_size = 300
        self.proxies = [] 
        self.stats = {} 
        self.lock = threading.Lock()
        self.file_path = file_path
        self.max_errors = max_errors
        self.session_pool = []
        self.session_pool_index = 0
        self.session_pool_expires_at = 0.0
        
        # database initialization
        try:
            from database import DatabaseManager
            self.db = DatabaseManager()
        except ImportError:
            self.db = None
            print("DatabaseManager not found. Session persistence disabled.")

        self.load_proxies()
        self.iterator = itertools.cycle(self.proxies) if self.proxies else None

    def _new_stat(self):
        return {
            "requests": 0, "errors": 0, "consecutive_errors": 0,
            "active": True, "start_time": None, "last_used": None,
            "cooldown_until": 0, "request_history": [],
            "rate_limit_history": []
        }

    def _ensure_stat(self, proxy, now=None):
        stat = self.stats.get(proxy)
        if not stat:
            stat = self._new_stat()
            if now is not None:
                stat["start_time"] = now
                stat["last_used"] = now
            self.stats[proxy] = stat
        return stat

    def _refresh_session_pool(self, now):
        if not self.db:
            self.session_pool = []
            self.session_pool_index = 0
            self.session_pool_expires_at = 0.0
            return
        if self.session_pool and now < self.session_pool_expires_at:
            return
        rows = self.db.get_proxies_with_session_data(count=self.session_pool_size)
        if rows:
            random.shuffle(rows)
            self.session_pool = rows
            self.session_pool_index = 0
        else:
            self.session_pool = []
            self.session_pool_index = 0
        self.session_pool_expires_at = now + self.session_pool_refresh_seconds

    def _trim_request_history(self, stat, now):
        history = stat.get("request_history", [])
        window_start = now - self.rps_window_seconds
        recent = [ts for ts in history if ts >= window_start]
        stat["request_history"] = recent
        return recent

    def _trim_rate_limit_history(self, stat, now):
        history = stat.get("rate_limit_history", [])
        window_start = now - self.rate_limit_window_seconds
        recent = [ts for ts in history if ts >= window_start]
        stat["rate_limit_history"] = recent
        return recent

    def _refresh_proxy_state(self, stat, now):
        if not stat.get("active", True) and now >= stat.get("cooldown_until", 0):
            # Quarantine ended: immediately return proxy to active pool.
            stat["active"] = True
            stat["consecutive_errors"] = 0

    def _is_proxy_available(self, stat, now):
        self._refresh_proxy_state(stat, now)
        return stat.get("active", True) and now >= stat.get("cooldown_until", 0)

    def _can_schedule_proxy(self, stat, now):
        recent = self._trim_request_history(stat, now)
        return len(recent) < self.max_requests_per_window

    def _register_proxy_request(self, stat, now):
        if stat.get("start_time") is None:
            stat["start_time"] = now
        stat["last_used"] = now
        stat["requests"] += 1
        if "request_history" not in stat:
            stat["request_history"] = []
        stat["request_history"].append(now)
        self._trim_request_history(stat, now)

    def load_proxies(self):
        # Prioritize DB if available
        if self.db:
            self.load_proxies_from_db()
            if self.proxies: return

        # Fallback to local file if DB empty
        try:
            with open(self.file_path, 'r') as f:
                data = json.load(f)
                
            loaded_proxies = []
            for p in data.get('proxies', []):
                if p.get('alive'):
                    proto = p.get('protocol', 'http')
                    ip = p.get('ip')
                    port = p.get('port')
                    
                    if not ip or not port: continue
                        
                    proxy_url = f"{proto}://{ip}:{port}"
                    loaded_proxies.append(proxy_url)
                    
                    if proxy_url not in self.stats:
                        self.stats[proxy_url] = self._new_stat()
            
            random.shuffle(loaded_proxies)
            self.proxies = loaded_proxies
            self.iterator = itertools.cycle(self.proxies) if self.proxies else None
        except Exception:
            self.proxies = []

    def load_proxies_from_db(self):
        if not self.db: return
        try:
            proxies = self.db.get_active_proxies()
            if proxies:
                self.proxies = proxies
                random.shuffle(self.proxies)
                self.iterator = itertools.cycle(self.proxies)
                
                for p in self.proxies:
                    if p not in self.stats:
                        self.stats[p] = self._new_stat()
                print(f"Loaded {len(self.proxies)} Verified Active proxies from DB.")
        except Exception as e:
            print(f"Error loading from DB: {e}")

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
            response = requests.post('https://api.gofile.io/accounts', headers=headers, proxies=proxies, timeout=10, verify=False)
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
            response = requests.get('https://gofile.io/dist/js/config.js', headers=headers, cookies=cookies, proxies=proxies, timeout=10, verify=False)
            if response.status_code == 200:
                match = re.search(r'appdata\.wt\s*=\s*"([^"]+)"', response.text)
                if match:
                    return match.group(1)
            return None
        except Exception:
            return None

    def get_proxy(self):
        if not self.proxies: return None
        with self.lock:
            now = time.time()
            attempts = len(self.proxies)
            for _ in range(attempts):
                if not self.iterator: return None
                proxy = next(self.iterator)
                stat = self.stats.get(proxy, {})
                
                if self._is_proxy_available(stat, now):
                    if not self._can_schedule_proxy(stat, now):
                        continue
                    self._register_proxy_request(stat, now)
                    return proxy
            return None

    def get_proxy_with_session(self):
        if not self.db:
            return None, None

        now = time.time()
        with self.lock:
            self._refresh_session_pool(now)
            if not self.session_pool:
                return None, None

            attempts = len(self.session_pool)
            for _ in range(attempts):
                if self.session_pool_index >= len(self.session_pool):
                    self.session_pool_index = 0

                session_data = self.session_pool[self.session_pool_index]
                self.session_pool_index += 1

                proxy = session_data.get("proxy_url")
                token = session_data.get("token")
                wt = session_data.get("wt")
                if not proxy or not token or not wt:
                    continue

                stat = self._ensure_stat(proxy, now=now)
                if not self._is_proxy_available(stat, now):
                    continue
                if not self._can_schedule_proxy(stat, now):
                    continue

                self._register_proxy_request(stat, now)
                return proxy, self._make_headers(session_data)

        return None, None

    def _make_headers(self, session_data):
        return {
            'accept': '*/*',
            'accept-language': 'ko-KR,ko;q=0.9',
            'authorization': f"Bearer {session_data['token']}",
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
            'x-website-token': session_data['wt'],
        }

    def report_success(self, proxy):
        with self.lock:
            if proxy in self.stats:
                self.stats[proxy]["consecutive_errors"] = 0
                self.stats[proxy]["active"] = True

    def report_rate_limit(self, proxy, cooldown=None):
        with self.lock:
            if proxy in self.stats:
                stat = self.stats[proxy]
                now = time.time()
                wait = cooldown if cooldown is not None else self.rate_limit_cooldown_seconds
                stat["cooldown_until"] = max(stat.get("cooldown_until", 0), now + wait)
                if "rate_limit_history" not in stat:
                    stat["rate_limit_history"] = []
                stat["rate_limit_history"].append(now)
                self._trim_rate_limit_history(stat, now)
                # 429 is not a dead-proxy signal, so keep proxy active and reset burst error streak.
                stat["active"] = True
                stat["consecutive_errors"] = 0

    def report_error(self, proxy):
        with self.lock:
            if proxy in self.stats:
                stat = self.stats[proxy]
                stat["errors"] += 1
                stat["consecutive_errors"] += 1
                
                # Aggressive policy: keep proxies in rotation with short penalties,
                # quarantine only after very long consecutive failure streaks.
                ce = stat["consecutive_errors"]
                
                if ce < 20:
                    wait = 1
                elif ce < 50:
                    wait = 3
                elif ce < 100:
                    wait = 8
                else: 
                    # Temporary quarantine instead of permanent death.
                    wait = self.quarantine_seconds
                    stat["active"] = False 
                
                stat["cooldown_until"] = time.time() + wait

    def get_stats_df(self):
        """Returns a list of dicts suitable for creating a DataFrame"""
        stats_list = []
        with self.lock:
            current_time = time.time()
            for proxy, data in self.stats.items():
                if proxy not in self.proxies and proxy not in self.stats: continue
                
                reqs = data["requests"]
                errs = data["errors"]
                now = time.time()
                self._refresh_proxy_state(data, now)
                active = data.get("active", True)

                # Check session status
                has_session = "No"
                if self.db:
                    sess = self.db.get_session(proxy)
                    if sess: has_session = "Yes"

                # Calculate Req/s over a sliding 5-second window
                history = data.get("request_history", [])
                window_start = current_time - self.rps_window_seconds
                recent = [ts for ts in history if ts >= window_start]
                data["request_history"] = recent
                rps = len(recent) / self.rps_window_seconds
                rate_limited_1m = len(self._trim_rate_limit_history(data, now))

                # Status string with cooldown info
                cooldown = data.get("cooldown_until", 0)
                if not active:
                    remaining = max(0, int(cooldown - now))
                    health = f"🟠 Qrn({remaining}s)"
                elif now < cooldown:
                    remaining = int(cooldown - now)
                    health = f"⏳ Cool({remaining}s)"
                else:
                    health = "🟢 Active"
                
                stats_list.append({
                    "Proxy": proxy.replace("http://", "").replace("https://", "") if proxy else "None",
                    "Health": health,
                    "Session": has_session,
                    "Requests": reqs,
                    "Errors": errs,
                    "C.Err": data["consecutive_errors"],
                    "Req/s": round(rps, 2),
                    "429/1m": rate_limited_1m,
                    "Error Rate": f"{(errs/reqs*100):.1f}%" if reqs > 0 else "0%"
                })
        return stats_list
