import unittest

from wb_fbs_sync.wb import Wildberries


CONTENT = "https://content-api.wildberries.ru"
MARKETPLACE = "https://marketplace-api.wildberries.ru"
SANDBOX_CONTENT = "https://content-api-sandbox.wildberries.ru"
SANDBOX_MARKETPLACE = "https://marketplace-api-sandbox.wildberries.ru"


class EndpointTest(unittest.TestCase):
    def test_official_pairs_and_loopback_are_accepted(self):
        for content, marketplace in ((CONTENT, MARKETPLACE), (SANDBOX_CONTENT, SANDBOX_MARKETPLACE)):
            with self.subTest(content=content):
                api = Wildberries(content, marketplace, "local-placeholder")
                self.assertTrue(api.remote)
                self.assertEqual(marketplace, api.marketplace_url)
        local = Wildberries("http://127.0.0.1:1234", "http://127.0.0.1:5678", "")
        self.assertFalse(local.remote)

    def test_mixed_environments_and_untrusted_origins_are_rejected(self):
        origins = (
            (CONTENT, SANDBOX_MARKETPLACE),
            (CONTENT, "http://127.0.0.1:5678"),
            ("https://content-api.wildberries.ru.example.com", MARKETPLACE),
            (CONTENT + "/other", MARKETPLACE),
            (CONTENT + "?foo=bar", MARKETPLACE),
            ("https://user@content-api.wildberries.ru", MARKETPLACE),
        )
        for content, marketplace in origins:
            with self.subTest(content=content, marketplace=marketplace):
                with self.assertRaises(ValueError):
                    Wildberries(content, marketplace, "local-placeholder")

    def test_remote_requires_credentials(self):
        with self.assertRaises(ValueError):
            Wildberries(CONTENT, MARKETPLACE, "")
