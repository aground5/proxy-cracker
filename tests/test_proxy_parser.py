import unittest

from proxy_cracker.proxy_parser import ProxyParseError, parse_proxy_text


class TestProxyParser(unittest.TestCase):
    def test_parse_multiple_lines(self) -> None:
        text = """
        http://127.0.0.1:8080 rps=2
        socks5://127.0.0.1:1080,1.5
        """
        parsed = parse_proxy_text(text, default_rps=1.0)
        self.assertEqual(len(parsed), 2)
        self.assertEqual(parsed[0].max_rps, 2.0)
        self.assertEqual(parsed[1].max_rps, 1.5)

    def test_deduplicate(self) -> None:
        text = """
        http://127.0.0.1:8080
        http://127.0.0.1:8080
        """
        parsed = parse_proxy_text(text)
        self.assertEqual(len(parsed), 1)

    def test_invalid_scheme(self) -> None:
        with self.assertRaises(ProxyParseError):
            parse_proxy_text("ftp://127.0.0.1:21")


if __name__ == "__main__":
    unittest.main()
