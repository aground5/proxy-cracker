import asyncio
import unittest

from proxy_cracker.bot_worker import run_request
from proxy_cracker.transport import HttpxTransport


class TestProxySchemeSupport(unittest.TestCase):
    def test_async_request_accepts_socks4_scheme(self) -> None:
        result = asyncio.run(
            run_request(
                url="https://example.com",
                proxy_url="socks4://127.0.0.1:1",
                timeout_sec=0.2,
            )
        )
        self.assertFalse(result.ok)
        self.assertNotIn("Unknown scheme for proxy URL", result.error or "")

    def test_sync_transport_accepts_socks4_scheme(self) -> None:
        transport = HttpxTransport()
        result = transport.health_check(
            url="https://example.com",
            proxy_url="socks4://127.0.0.1:1",
            timeout_sec=0.2,
        )
        self.assertFalse(result.ok)
        self.assertNotIn("Unknown scheme for proxy URL", result.error or "")


if __name__ == "__main__":
    unittest.main()
