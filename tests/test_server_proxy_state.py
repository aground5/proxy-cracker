import unittest
from datetime import datetime, timezone

try:
    from proxy_cracker.server.api import _clear_proxy_session, _should_reset_proxy_session
    from proxy_cracker.server.models import ProxyRecord, ProxyState

    _HAS_SERVER_DEPS = True
except ModuleNotFoundError:
    _HAS_SERVER_DEPS = False


@unittest.skipUnless(_HAS_SERVER_DEPS, "server dependencies not installed")
class TestServerProxyState(unittest.TestCase):
    def test_should_reset_session_on_auth_http_status(self) -> None:
        self.assertTrue(
            _should_reset_proxy_session(
                http_status=401,
                api_status=None,
                error=None,
            )
        )
        self.assertTrue(
            _should_reset_proxy_session(
                http_status=403,
                api_status=None,
                error=None,
            )
        )

    def test_should_reset_session_on_token_markers(self) -> None:
        self.assertTrue(
            _should_reset_proxy_session(
                http_status=200,
                api_status="error-token-expired",
                error=None,
            )
        )
        self.assertTrue(
            _should_reset_proxy_session(
                http_status=500,
                api_status=None,
                error="authorization failed",
            )
        )

    def test_should_not_reset_for_generic_failures(self) -> None:
        self.assertFalse(
            _should_reset_proxy_session(
                http_status=404,
                api_status="error-notFound",
                error="request returned 404",
            )
        )

    def test_clear_proxy_session(self) -> None:
        now = datetime.now(timezone.utc)
        proxy = ProxyRecord(
            proxy_url="socks5://1.2.3.4:1080",
            scheme="socks5",
            host="1.2.3.4",
            port=1080,
            max_rps=1.0,
            state=ProxyState.ACTIVE,
            session_token="token",
            session_wt="wt",
            session_account_id="acct",
            session_root_folder="root",
        )
        _clear_proxy_session(proxy, now)
        self.assertIsNone(proxy.session_token)
        self.assertIsNone(proxy.session_wt)
        self.assertIsNone(proxy.session_account_id)
        self.assertIsNone(proxy.session_root_folder)
        self.assertEqual(proxy.session_updated_at, now)


if __name__ == "__main__":
    unittest.main()
