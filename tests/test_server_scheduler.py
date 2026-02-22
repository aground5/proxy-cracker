import unittest

try:
    from proxy_cracker.server.scheduler import (
        build_request_url,
        compute_cooldown,
        encode_base62,
        should_isolate,
    )
    _HAS_SERVER_DEPS = True
except ModuleNotFoundError:
    _HAS_SERVER_DEPS = False


@unittest.skipUnless(_HAS_SERVER_DEPS, "server dependencies not installed")
class TestServerSchedulerUtils(unittest.TestCase):
    def test_encode_base62_length(self) -> None:
        key = encode_base62(12345, width=6)
        self.assertEqual(len(key), 6)
        self.assertTrue(key.isalnum())

    def test_build_request_url_gofile(self) -> None:
        url = build_request_url("https://api.gofile.io/contents", "Ab12Cd", "gofile")
        self.assertEqual(url, "https://api.gofile.io/contents/Ab12Cd?page=1&pageSize=1")

    def test_compute_cooldown(self) -> None:
        self.assertEqual(compute_cooldown(1.0, 120.0, 1), 1.0)
        self.assertEqual(compute_cooldown(1.0, 120.0, 4), 8.0)

    def test_should_isolate(self) -> None:
        self.assertTrue(
            should_isolate(
                consecutive_failures=7,
                recent_failures=0,
                recent_total=0,
                isolate_after_consecutive_failures=6,
                failure_rate_threshold=0.7,
                failure_rate_min_samples=10,
            )
        )
        self.assertTrue(
            should_isolate(
                consecutive_failures=1,
                recent_failures=8,
                recent_total=10,
                isolate_after_consecutive_failures=6,
                failure_rate_threshold=0.7,
                failure_rate_min_samples=10,
            )
        )
        self.assertFalse(
            should_isolate(
                consecutive_failures=1,
                recent_failures=3,
                recent_total=10,
                isolate_after_consecutive_failures=6,
                failure_rate_threshold=0.7,
                failure_rate_min_samples=10,
            )
        )


if __name__ == "__main__":
    unittest.main()
