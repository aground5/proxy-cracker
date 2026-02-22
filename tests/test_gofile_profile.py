import unittest

from proxy_cracker.gofile_profile import (
    content_request_headers,
    extract_website_token,
    parse_account_create_response,
    parse_content_api_status,
)


class TestGofileProfile(unittest.TestCase):
    def test_parse_account_create_response(self) -> None:
        payload = '{"status":"ok","data":{"token":"abc","id":"u1","rootFolder":"rf"}}'
        parsed = parse_account_create_response(payload)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertEqual(parsed["token"], "abc")

    def test_extract_website_token(self) -> None:
        text = 'window.appdata = {}; appdata.wt = "token123";'
        self.assertEqual(extract_website_token(text), "token123")

    def test_parse_content_api_status(self) -> None:
        self.assertEqual(parse_content_api_status('{"status":"ok"}'), "ok")
        self.assertEqual(parse_content_api_status('{"status":"error-notFound"}'), "error-notFound")
        self.assertIsNone(parse_content_api_status("not-json"))

    def test_content_headers(self) -> None:
        headers = content_request_headers("acc", "wt")
        self.assertEqual(headers["authorization"], "Bearer acc")
        self.assertEqual(headers["x-website-token"], "wt")


if __name__ == "__main__":
    unittest.main()
