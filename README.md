# proxy-cracker

고도화된 프록시 크롤링 오케스트레이션 시스템입니다.

- Async FastAPI control-plane server
- DB 기반 task queue/scheduler
- Bot pull-worker (server에서 task 수신 후 실행)
- Proxy discovery/health/session/crawl pipeline
- Telemetry 이벤트를 WebSocket으로 프론트엔드 실시간 반영

## 아키텍처

### Server (Control Plane)
- 파일:
  - `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/server/app.py`
  - `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/server/api.py`
  - `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/server/scheduler.py`
  - `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/server/models.py`
  - `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/server/static/index.html`
- 역할:
  - 프록시 discovery/import
  - health check/session bootstrap/crawl task 큐 생성
  - 봇 등록/heartbeat/task assignment/task result 수집
  - telemetry 저장 + websocket broadcast
  - 대시보드 제공(`/`)

### Bot Worker
- 파일: `/Users/k2zoo/Documents/coding/proxy-cracker/proxy_cracker/bot_worker.py`
- 역할:
  - `poll-task`로 작업 pull
  - 프록시 통해 실제 HTTP 요청 실행
  - gofile 세션 생성 (`/accounts` + `config.js wt`)
  - 크롤링 결과/에러/latency 전송
  - telemetry event 전송

## DB 스키마 (핵심)
- `proxy_records`: 프록시 상태/레이트/세션 정보
- `task_queue`: health/session/crawl 작업 큐
- `crawl_jobs`: 크롤링 잡
- `crawl_results`: 결과 저장(요청 키 unique)
- `bot_nodes`: 봇 상태/heartbeat
- `telemetry_events`: 이벤트 로그
- `proxy_outcomes`: 프록시 성공/실패 이력
- `key_stream_state`: 6자리 key 스트림 상태

## 설치
```bash
cd /Users/k2zoo/Documents/coding/proxy-cracker
python3 -m pip install -e .
```

## 실행

### 1) 서버 시작
```bash
proxy-cracker serve \
  --host 0.0.0.0 \
  --port 8080 \
  --database-url sqlite+aiosqlite:///./proxy_cracker_server.db
```

또는
```bash
proxy-cracker-server --host 0.0.0.0 --port 8080 --database-url sqlite+aiosqlite:///./proxy_cracker_server.db
```

### 2) 프록시 발견/등록
```bash
curl -s http://127.0.0.1:8080/api/proxies/discover \
  -H 'content-type: application/json' \
  -d '{"default_rps":1.0,"timeout_sec":20,"geonode_pages":3,"max_proxies":300,"shuffle":true}'
```

### 3) 작업 생성
```bash
curl -s http://127.0.0.1:8080/api/jobs \
  -H 'content-type: application/json' \
  -d '{"base_url":"https://api.gofile.io/contents","target_count":1000,"profile":"gofile"}'
```

### 4) 봇 실행 (여러 개 가능)
```bash
proxy-cracker run-async-bot \
  --server-url http://127.0.0.1:8080 \
  --name bot-1 \
  --concurrency 10 \
  --result-batch-size 20 \
  --result-flush-interval 0.5
```

또는
```bash
proxy-cracker-bot --server-url http://127.0.0.1:8080 --name bot-1
```

### 5) 실시간 대시보드
- 브라우저에서 `http://127.0.0.1:8080/`

## API 요약
- `POST /api/proxies/import`
- `POST /api/proxies/discover`
- `GET /api/proxies`
- `POST /api/jobs`
- `GET /api/jobs`
- `GET /api/dashboard`
- `POST /api/bots/register`
- `POST /api/bots/{bot_id}/heartbeat`
- `POST /api/bots/{bot_id}/poll-task`
- `POST /api/bots/{bot_id}/tasks/{task_id}/result`
- `POST /api/bots/{bot_id}/tasks/result-batch`
- `POST /api/bots/{bot_id}/telemetry`
- `GET /api/bots`
- `WS /ws/telemetry`

## 성능 튜닝 (캐시/버퍼)
- `PROXY_CRACKER_DASHBOARD_CACHE_TTL_SEC` (기본 `1.0`)
- `PROXY_CRACKER_TELEMETRY_FLUSH_INTERVAL_SEC` (기본 `0.5`)
- `PROXY_CRACKER_TELEMETRY_FLUSH_BATCH_SIZE` (기본 `200`)
- `PROXY_CRACKER_TELEMETRY_QUEUE_MAX_SIZE` (기본 `10000`)
- `PROXY_CRACKER_TELEMETRY_RECENT_EVENTS_MAX` (기본 `1000`)

## 기존 CLI 워커
기존 단일 프로세스 CLI(`run-bot`)도 그대로 유지됩니다.
신규 시스템은 서버-봇 분리형으로 병행 제공됩니다.
