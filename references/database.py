import sqlite3
import threading
from datetime import datetime
import json
import os

class DatabaseManager:
    def __init__(self, db_path="gofile_discovery.db"):
        self.db_path = db_path
        self.lock = threading.Lock()
        self.init_db()

    def init_db(self):
        try:
            with self.lock:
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

                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS proxy_list (
                            proxy_url TEXT PRIMARY KEY,
                            latency REAL,
                            status TEXT,
                            protocol TEXT,
                            country TEXT,
                            uptime REAL,
                            last_checked DATETIME
                        )
                    ''')
                    
                    # Proxy Sessions Table
                    cursor.execute('''
                        CREATE TABLE IF NOT EXISTS proxy_sessions (
                            proxy_url TEXT PRIMARY KEY,
                            token TEXT,
                            x_website_token TEXT,
                            account_id TEXT,
                            root_folder TEXT,
                            created_at DATETIME,
                            last_used DATETIME
                        )
                    ''')
                    
                    conn.commit()
        except sqlite3.Error as e:
            print(f"Database init error: {e}")

    def save_proxy(self, proxy_data):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute('''
                        INSERT OR REPLACE INTO proxy_list (proxy_url, latency, status, protocol, country, uptime, last_checked)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                    ''', (
                        proxy_data.get('url'),
                        proxy_data.get('latency', 0.0),
                        proxy_data.get('status', 'unknown'),
                        proxy_data.get('protocol', 'http'),
                        proxy_data.get('country', 'unknown'),
                        proxy_data.get('uptime', 0.0),
                        datetime.now().isoformat()
                    ))
                    conn.commit()
            except sqlite3.Error as e:
                print(f"Database error (save_proxy): {e}")

    def get_active_proxies(self):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT proxy_url FROM proxy_list WHERE status = 'active' ORDER BY latency ASC")
                    return [row[0] for row in cursor.fetchall()]
            except sqlite3.Error:
                return []

    def get_all_proxies(self):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT proxy_url FROM proxy_list")
                    return {row[0] for row in cursor.fetchall()}
            except sqlite3.Error:
                return set()

    def save_session(self, proxy_url, session_data):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    ts = session_data.get('created_at')
                    if isinstance(ts, (int, float)):
                        created_at = datetime.fromtimestamp(ts).isoformat()
                    else:
                        created_at = datetime.now().isoformat()
                        
                    cursor.execute('''
                        INSERT OR REPLACE INTO proxy_sessions (proxy_url, token, x_website_token, account_id, root_folder, created_at, last_used)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                    ''', (
                        proxy_url,
                        session_data.get('token'),
                        session_data.get('wt'),
                        session_data.get('account_id'),
                        session_data.get('root_folder'),
                        created_at,
                        datetime.now().isoformat()
                    ))
                    conn.commit()
            except sqlite3.Error as e:
                print(f"Database error (save_session): {e}")

    def get_session(self, proxy_url):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT token, x_website_token, account_id, root_folder, created_at FROM proxy_sessions WHERE proxy_url = ?", (proxy_url,))
                    row = cursor.fetchone()
                    if row:
                        return {
                            'token': row[0],
                            'wt': row[1],
                            'account_id': row[2],
                            'root_folder': row[3],
                            'created_at': row[4]
                        }
                    return None
            except sqlite3.Error:
                return None
                
    def get_proxies_without_session(self):
        """Returns active proxies that do NOT have a session yet"""
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    # Select from list where status is active AND not in sessions table
                    cursor.execute('''
                        SELECT l.proxy_url 
                        FROM proxy_list l
                        LEFT JOIN proxy_sessions s ON l.proxy_url = s.proxy_url
                        WHERE l.status = 'active' AND s.proxy_url IS NULL
                    ''')
                    return [row[0] for row in cursor.fetchall()]
            except sqlite3.Error:
                return []

    def get_proxy_with_session(self):
        """Returns a single active proxy URL that HAS a session, prioritized by latency/availability"""
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    # Join list and sessions, ensure active and session exists
                    cursor.execute('''
                        SELECT l.proxy_url 
                        FROM proxy_list l
                        JOIN proxy_sessions s ON l.proxy_url = s.proxy_url
                        WHERE l.status = 'active'
                        ORDER BY RANDOM() LIMIT 1
                    ''')
                    row = cursor.fetchone()
                    return row[0] if row else None
            except sqlite3.Error:
                return None

    def get_proxies_with_session(self, count=50):
        """Returns a list of active proxy URLs that HAVE a session, prioritized by random selection"""
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute('''
                        SELECT l.proxy_url 
                        FROM proxy_list l
                        JOIN proxy_sessions s ON l.proxy_url = s.proxy_url
                        WHERE l.status = 'active'
                        ORDER BY RANDOM() LIMIT ?
                    ''', (count,))
                    return [row[0] for row in cursor.fetchall()]
            except sqlite3.Error:
                return []

    def get_proxies_with_session_data(self, count=200):
        """Returns active proxies with session payload needed for request headers."""
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute('''
                        SELECT l.proxy_url, s.token, s.x_website_token, s.account_id, s.root_folder, s.created_at
                        FROM proxy_list l
                        JOIN proxy_sessions s ON l.proxy_url = s.proxy_url
                        WHERE l.status = 'active'
                          AND s.token IS NOT NULL
                          AND s.x_website_token IS NOT NULL
                        ORDER BY RANDOM() LIMIT ?
                    ''', (count,))
                    rows = cursor.fetchall()
                    return [
                        {
                            "proxy_url": row[0],
                            "token": row[1],
                            "wt": row[2],
                            "account_id": row[3],
                            "root_folder": row[4],
                            "created_at": row[5],
                        }
                        for row in rows
                    ]
            except sqlite3.Error:
                return []

    def log_result(self, content_id, status, response_code, data):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute('''
                        INSERT OR REPLACE INTO discovery_logs (content_id, status, response_code, data, discovered_at)
                        VALUES (?, ?, ?, ?, ?)
                    ''', (content_id, status, response_code, json.dumps(data), datetime.now().isoformat()))
                    conn.commit()
            except sqlite3.Error as e:
                print(f"Database error (log_result): {e}")

    def get_stats(self):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT COUNT(*) FROM discovery_logs")
                    total = cursor.fetchone()[0]
                    cursor.execute("SELECT COUNT(*) FROM discovery_logs WHERE status = 'success'")
                    found = cursor.fetchone()[0]
                    return total, found
            except sqlite3.Error:
                return 0, 0

    def exists(self, content_id):
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT 1 FROM discovery_logs WHERE content_id = ?", (content_id,))
                    return cursor.fetchone() is not None
            except sqlite3.Error:
                return False

    def get_all_scanned_ids(self):
        """Returns a set of all content_ids already in the database for memory caching"""
        with self.lock:
            try:
                with sqlite3.connect(self.db_path) as conn:
                    cursor = conn.cursor()
                    cursor.execute("SELECT content_id FROM discovery_logs")
                    return {row[0] for row in cursor.fetchall()}
            except sqlite3.Error:
                return set()
