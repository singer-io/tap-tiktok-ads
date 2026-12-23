import json
import os
import tempfile
import unittest
from datetime import timedelta
from unittest import mock

from singer import utils

from tap_tiktok_ads.client import TikTokClient, TikTokAdsClientError


class MockResponse:
    def __init__(self, status_code, body=None):
        self.status_code = status_code
        self._body = body if body is not None else {}

    def json(self):
        return self._body


OK = {"code": 0, "message": "OK", "data": {}}


def refresh_response(refresh_token="new_refresh", **extra):
    data = {"access_token": "new_access", "refresh_token": refresh_token, "expires_in": 86400,
            "refresh_token_expires_in": 31536000}
    data.update(extra)
    return MockResponse(200, {"code": 0, "message": "OK", "data": data})


class TokenRotationBase(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp_dir.cleanup)
        self.config_path = os.path.join(self.tmp_dir.name, "config.json")
        self.config = {
            "access_token": "old_access",
            "refresh_token": "old_refresh",
            "app_id": "app",
            "secret": "secret",
            "accounts": ["1"],
        }
        self.write_config()

    def write_config(self):
        with open(self.config_path, "w", encoding="utf-8") as file:
            json.dump(self.config, file)

    def read_config(self):
        with open(self.config_path, encoding="utf-8") as file:
            return json.load(file)

    def make_client(self, sandbox="false"):
        return TikTokClient(self.config["access_token"], ["1"], sandbox, config=self.config,
                            config_path=self.config_path)


class TestRefreshAccessToken(TokenRotationBase):
    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    def test_refresh_persists_rotated_tokens(self, mock_post):
        """The new access/refresh tokens and their expiries are written to the config file."""
        mock_post.return_value = refresh_response()
        client = self.make_client()

        client._refresh_access_token()

        saved = self.read_config()
        self.assertEqual(saved["access_token"], "new_access")
        self.assertEqual(saved["refresh_token"], "new_refresh")
        self.assertIn("access_token_expires_at", saved)
        self.assertIn("refresh_token_expires_at", saved)
        self.assertEqual(saved["app_id"], "app")
        self.assertEqual(client.config["refresh_token"], "new_refresh")
        _, kwargs = mock_post.call_args
        self.assertEqual(kwargs["json"], {"app_id": "app", "secret": "secret", "refresh_token": "old_refresh"})

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    def test_refresh_without_new_refresh_token_keeps_old(self, mock_post):
        mock_post.return_value = refresh_response(refresh_token=None)
        client = self.make_client()

        client._refresh_access_token()

        self.assertEqual(self.read_config()["refresh_token"], "old_refresh")

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    def test_refresh_api_error_raises_and_keeps_config(self, mock_post):
        mock_post.return_value = MockResponse(200, {"code": 40105, "message": "bad refresh token"})
        client = self.make_client()

        with self.assertRaises(TikTokAdsClientError):
            client._refresh_access_token()

        self.assertEqual(self.read_config()["refresh_token"], "old_refresh")

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    def test_expired_refresh_token_raises_without_calling_api(self, mock_post):
        self.config["refresh_token_expires_at"] = utils.strftime(utils.now() - timedelta(days=1))
        client = self.make_client()

        with self.assertRaises(TikTokAdsClientError) as ctx:
            client._refresh_access_token()

        self.assertIn("re-authorize", str(ctx.exception))
        mock_post.assert_not_called()


class TestRefreshTriggers(TokenRotationBase):
    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_request_400_refreshes_and_retries_once(self, _check, mock_request, mock_post):
        mock_post.return_value = refresh_response()
        mock_request.side_effect = [MockResponse(400), MockResponse(200, OK)]
        client = self.make_client()

        result = client.request("GET", path="campaign/get/", params={"page": 1})

        self.assertEqual(result, OK)
        self.assertEqual(mock_request.call_count, 2)
        first, second = mock_request.call_args_list
        self.assertEqual(first[1]["headers"]["Access-Token"], "old_access")
        self.assertEqual(second[1]["headers"]["Access-Token"], "new_access")
        # query params are kept on the retry
        self.assertEqual(first[0][1], second[0][1])
        self.assertIn("page=1", second[0][1])

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_request_400_twice_does_not_loop(self, _check, mock_request, mock_post):
        mock_post.return_value = refresh_response()
        mock_request.return_value = MockResponse(400)
        client = self.make_client()

        with self.assertRaises(Exception):
            client.request("GET", path="campaign/get/")

        self.assertEqual(mock_post.call_count, 1)
        self.assertEqual(mock_request.call_count, 2)

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_request_400_without_refresh_config_does_not_refresh(self, _check, mock_request, mock_post):
        for key in ("refresh_token", "app_id", "secret"):
            self.config.pop(key)
        mock_request.return_value = MockResponse(400)
        client = self.make_client()

        with self.assertRaises(Exception):
            client.request("GET", path="campaign/get/")

        mock_post.assert_not_called()
        self.assertEqual(mock_request.call_count, 1)

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_expiring_access_token_is_refreshed_before_request(self, _check, mock_request, mock_post):
        self.config["access_token_expires_at"] = utils.strftime(utils.now() + timedelta(seconds=60))
        mock_post.return_value = refresh_response()
        mock_request.return_value = MockResponse(200, OK)
        client = self.make_client()

        client.request("GET", path="campaign/get/")

        self.assertEqual(mock_post.call_count, 1)
        self.assertEqual(mock_request.call_args[1]["headers"]["Access-Token"], "new_access")

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_valid_access_token_is_not_refreshed(self, _check, mock_request, mock_post):
        self.config["access_token_expires_at"] = utils.strftime(utils.now() + timedelta(hours=10))
        mock_request.return_value = MockResponse(200, OK)
        client = self.make_client()

        client.request("GET", path="campaign/get/")

        mock_post.assert_not_called()

    @mock.patch("tap_tiktok_ads.client.requests.Session.post")
    @mock.patch("tap_tiktok_ads.client.requests.Session.get")
    def test_check_access_token_400_refreshes_and_retries(self, mock_get, mock_post):
        mock_post.return_value = refresh_response()
        mock_get.side_effect = [MockResponse(400), MockResponse(200, OK)]
        client = self.make_client(sandbox="true")

        self.assertTrue(client.check_access_token())

        self.assertEqual(mock_post.call_count, 1)
        self.assertEqual(mock_get.call_args_list[1][1]["headers"]["Access-Token"], "new_access")

    @mock.patch("tap_tiktok_ads.client.LOGGER")
    @mock.patch("tap_tiktok_ads.client.requests.Session.request")
    @mock.patch("tap_tiktok_ads.client.TikTokClient.check_access_token")
    def test_warns_when_refresh_token_expires_soon(self, _check, mock_request, mock_logger):
        self.config["refresh_token_expires_at"] = utils.strftime(utils.now() + timedelta(days=5))
        mock_request.return_value = MockResponse(200, OK)
        client = self.make_client()

        client.request("GET", path="campaign/get/")
        client.request("GET", path="campaign/get/")

        self.assertEqual(mock_logger.warning.call_count, 1)
