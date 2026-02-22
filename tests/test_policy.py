import unittest

from proxy_cracker.policy import ProxyPolicy


class TestProxyPolicy(unittest.TestCase):
    def test_cooldown_exponential(self) -> None:
        policy = ProxyPolicy(base_cooldown_sec=1, max_cooldown_sec=8)
        self.assertEqual(policy.cooldown_after_failure(1), 1)
        self.assertEqual(policy.cooldown_after_failure(2), 2)
        self.assertEqual(policy.cooldown_after_failure(3), 4)
        self.assertEqual(policy.cooldown_after_failure(5), 8)

    def test_isolate_by_consecutive_failures(self) -> None:
        policy = ProxyPolicy(isolate_after_consecutive_failures=4)
        self.assertFalse(policy.should_isolate(3, recent_failures=0, recent_total=0))
        self.assertTrue(policy.should_isolate(4, recent_failures=0, recent_total=0))

    def test_isolate_by_failure_rate(self) -> None:
        policy = ProxyPolicy(
            isolate_after_consecutive_failures=100,
            failure_rate_window=20,
            failure_rate_threshold=0.5,
            failure_rate_min_samples=10,
        )
        self.assertFalse(policy.should_isolate(1, recent_failures=4, recent_total=9))
        self.assertTrue(policy.should_isolate(1, recent_failures=5, recent_total=10))


if __name__ == "__main__":
    unittest.main()
