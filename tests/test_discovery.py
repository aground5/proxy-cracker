import unittest

from proxy_cracker.discovery import _iter_proxy_urls_from_text, default_discovery_sources, proxies_to_import_text


class TestDiscovery(unittest.TestCase):
    def test_parse_mixed_list(self) -> None:
        text = "http://1.1.1.1:80\n2.2.2.2:8080\nsocks5://3.3.3.3:1080"
        proxies = list(_iter_proxy_urls_from_text(text, default_scheme="http"))
        self.assertEqual(
            proxies,
            [
                "http://1.1.1.1:80",
                "http://2.2.2.2:8080",
                "socks5://3.3.3.3:1080",
            ],
        )

    def test_invalid_tokens_filtered(self) -> None:
        text = "not-a-proxy\nhttp://:80\n4.4.4.4:notport\n5.5.5.5:9000"
        proxies = list(_iter_proxy_urls_from_text(text, default_scheme="http"))
        self.assertEqual(proxies, ["http://5.5.5.5:9000"])

    def test_export_import_lines(self) -> None:
        lines = proxies_to_import_text(["http://1.1.1.1:80", "socks5://2.2.2.2:1080"], 1.5)
        self.assertIn("http://1.1.1.1:80 rps=1.5", lines)
        self.assertIn("socks5://2.2.2.2:1080 rps=1.5", lines)

    def test_default_sources_include_reference_list(self) -> None:
        sources = default_discovery_sources()
        names = {str(s.get("name")) for s in sources}
        self.assertIn("hookzof-socks5", names)
        self.assertIn("iplocate-mixed", names)
        iplocate = next(s for s in sources if s.get("name") == "iplocate-mixed")
        urls = list(iplocate.get("urls", []))
        self.assertTrue(any("refs/heads/main" in url for url in urls))


if __name__ == "__main__":
    unittest.main()
