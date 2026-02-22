import tempfile
import unittest

from proxy_cracker.bot import BotConfig, BotRunner
from proxy_cracker.db import Database
from proxy_cracker.transport import HttpxTransport, RequestResult


class TestBotGofile(unittest.TestCase):
    def _make_runner(self) -> tuple[BotRunner, Database]:
        tmp = tempfile.NamedTemporaryFile(suffix=".db")
        db = Database(tmp.name)
        config = BotConfig(healthcheck_url="https://gofile.io", crawler_profile="gofile")
        runner = BotRunner(db=db, transport=HttpxTransport(), config=config)
        self.addCleanup(db.close)
        self.addCleanup(tmp.close)
        return runner, db

    def test_build_gofile_url_adds_pagination(self) -> None:
        runner, _ = self._make_runner()
        url = runner._build_request_url("https://api.gofile.io/contents", "Ab12Cd")
        self.assertEqual(url, "https://api.gofile.io/contents/Ab12Cd?page=1&pageSize=1")

    def test_classify_not_found_as_success(self) -> None:
        runner, _ = self._make_runner()
        result = RequestResult(
            ok=True,
            status_code=200,
            body='{"status":"error-notFound"}',
            error=None,
            latency_ms=10,
        )
        success, api_status, err, rate_limited = runner._classify_request_result(result)
        self.assertTrue(success)
        self.assertEqual(api_status, "error-notFound")
        self.assertIsNone(err)
        self.assertFalse(rate_limited)

    def test_classify_rate_limited(self) -> None:
        runner, _ = self._make_runner()
        result = RequestResult(
            ok=False,
            status_code=429,
            body='{"status":"error-rateLimit"}',
            error="request returned 429",
            latency_ms=10,
        )
        success, api_status, err, rate_limited = runner._classify_request_result(result)
        self.assertFalse(success)
        self.assertEqual(api_status, "error-rateLimit")
        self.assertEqual(err, "rate_limited")
        self.assertTrue(rate_limited)


if __name__ == "__main__":
    unittest.main()
