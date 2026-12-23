from datetime import timedelta
from urllib.parse import urlencode
import backoff
import json
import os
import tempfile
import requests
import backoff
import singer

from singer import metrics, utils

# max tries for backoff
MAX_TRIES = 5
# default timeout for requests
REQUEST_TIMEOUT = 300
# refresh the access token this many seconds before it expires
ACCESS_TOKEN_EXPIRY_BUFFER = 300
# warn when the refresh token expires within this many days
REFRESH_TOKEN_WARN_DAYS = 30
REFRESH_TOKEN_PATH = 'oauth2/refresh_token/'

LOGGER = singer.get_logger()
ENDPOINT_VERSION = "v1.3"

# pylint: disable=missing-class-docstring
class TikTokAdsClientError(Exception):
    def __init__(self, message=None, response=None):
        super().__init__(message)
        self.message = message
        self.response = response


class TikTokForbiddenError(TikTokAdsClientError):
    """Raised when the API returns a 403 Forbidden or error code 40002 (no permission)."""
    pass

def should_retry(e):
    """ Return true if exception is required to retry otherwise return false """
    response = e.response
    error_code = response.json().get("code")
    # Backoff in case of below error codes. Refer doc: https://ads.tiktok.com/marketing_api/docs?rid=xmtaqatxqj8&id=1737172488964097
    # for more information.
    if error_code in (40100, 40200, 40201, 40202, 40700, 50000, 50002):
        return True
    if (type(e) == Exception and type(e.args[0][1]) == ConnectionResetError) or type(e) == ConnectionResetError:
        # Tap raises Exception: ConnectionResetError(104, 'Connection reset by peer').
        return True

class TikTokClient:
    def __init__(self,
                 access_token,
                 advertiser_id,
                 sandbox=False,
                 user_agent=None,
                 request_timeout=REQUEST_TIMEOUT,
                 config=None,
                 config_path=None):
        self.__access_token = access_token
        self.__user_agent = user_agent
        self.__session = requests.Session()
        self.__base_url = None
        self.__verified = False
        self.config = config or {}
        self.__config_path = config_path
        self.__refresh_warned = False
        self.sandbox  = True if str(sandbox).lower() == "true" else False

        # base URL prefix
        self.__base_url_prefix = 'business-api'
        # if the account is sandbox, change the URL prefix
        if self.sandbox:
            self.__base_url_prefix = 'sandbox-ads'
        self.__advertiser_id = advertiser_id

        # set request timeout from config param "request_timeout" value
        # If value is 0,"0","" or not passed then it set default to 300 seconds.
        if request_timeout and float(request_timeout):
            self.__request_timeout = float(request_timeout)
        else:
            self.__request_timeout = REQUEST_TIMEOUT

    # Backoff the request after 5 minutes in case of 50000 error code
    @backoff.on_exception(backoff.constant,
                          (TikTokAdsClientError),
                          max_tries=3,
                          interval=300, # 5 minutes
                          giveup=lambda e: not should_retry(e),
                          jitter=None)
    @backoff.on_exception(backoff.expo,
                          requests.Timeout, # backoff for "Timeout" error
                          max_tries=MAX_TRIES,
                          factor=2)
    def __enter__(self):
        self.__verified = self.check_access_token()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.__session.close()

    def _refresh_enabled(self):
        """Token refresh is optional: it needs refresh_token, app_id and secret in the config."""
        return all(self.config.get(key) for key in ('refresh_token', 'app_id', 'secret'))

    def _token_expiry(self, key):
        value = self.config.get(key)
        return utils.strptime_to_utc(value) if value else None

    def _refresh_if_expiring(self):
        """Refresh the access token before it expires, using the stored expiry."""
        if not self._refresh_enabled():
            return
        refresh_expiry = self._token_expiry('refresh_token_expires_at')
        if refresh_expiry and not self.__refresh_warned \
                and refresh_expiry - utils.now() < timedelta(days=REFRESH_TOKEN_WARN_DAYS):
            self.__refresh_warned = True
            LOGGER.warning('The refresh token expires at %s. Please re-authorize the connection '
                           'before then to avoid sync failures.', refresh_expiry.isoformat())
        access_expiry = self._token_expiry('access_token_expires_at')
        if access_expiry and access_expiry - utils.now() < timedelta(seconds=ACCESS_TOKEN_EXPIRY_BUFFER):
            self._refresh_access_token()

    def _refresh_access_token(self):
        """
        Exchange the refresh token for a new access token. TikTok rotates the refresh token on every
        refresh (the old one is invalidated), so the new tokens are persisted immediately.
        """
        refresh_expiry = self._token_expiry('refresh_token_expires_at')
        if refresh_expiry and refresh_expiry <= utils.now():
            raise TikTokAdsClientError(
                'The refresh token has expired. Please re-authorize the connection to generate a new token.')

        response = self.__session.post(
            url='https://{}.tiktok.com/open_api/{}/{}'.format(
                self.__base_url_prefix, ENDPOINT_VERSION, REFRESH_TOKEN_PATH),
            json={
                'app_id': self.config['app_id'],
                'secret': self.config['secret'],
                'refresh_token': self.config['refresh_token'],
            },
            headers={'Accept': 'application/json', 'Content-Type': 'application/json'},
            timeout=self.__request_timeout)
        if response.status_code != 200:
            raise TikTokAdsClientError(
                'Token refresh failed. Error code: {}'.format(response.status_code), response)
        body = response.json()
        if body.get('code') != 0:
            raise TikTokAdsClientError(
                'Token refresh failed. {}'.format(body.get('message', 'Unknown Error occurred.')), response)

        data = body.get('data') or {}
        now = utils.now()
        self.__access_token = data['access_token']
        self.config['access_token'] = data['access_token']
        # the new refresh token must be used for the next refresh
        self.config['refresh_token'] = data.get('refresh_token') or self.config['refresh_token']
        expires_in = data.get('expires_in', data.get('access_token_expires_in'))
        if expires_in:
            self.config['access_token_expires_at'] = utils.strftime(now + timedelta(seconds=int(expires_in)))
        refresh_expires_in = data.get('refresh_token_expires_in')
        if refresh_expires_in:
            self.config['refresh_token_expires_at'] = utils.strftime(now + timedelta(seconds=int(refresh_expires_in)))
        self._write_tokens_to_config()
        LOGGER.info('Access token refreshed.')

    def _write_tokens_to_config(self):
        """Persist the rotated tokens to the config file so the next run uses them."""
        if not self.__config_path:
            LOGGER.error('Tokens were refreshed but there is no config file to save them to. '
                         'The previous refresh token is no longer valid.')
            return
        keys = ('access_token', 'refresh_token', 'access_token_expires_at', 'refresh_token_expires_at')
        with open(self.__config_path, encoding='utf-8') as file:
            config = json.load(file)
        config.update({key: self.config[key] for key in keys if key in self.config})
        # atomic replace so a crash cannot leave a truncated config holding the only valid refresh token
        fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(self.__config_path)), suffix='.tmp')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as file:
                json.dump(config, file, indent=2)
            os.replace(tmp_path, self.__config_path)
        except Exception:
            os.remove(tmp_path)
            raise

    def _get_user_info(self):
        headers = {}
        if self.__user_agent:
            headers['User-Agent'] = self.__user_agent
        headers['Access-Token'] = self.__access_token
        headers['Accept'] = 'application/json'
        return self.__session.get(
            url='https://{}.tiktok.com/open_api/{}/user/info'.format(self.__base_url_prefix, ENDPOINT_VERSION),
            headers=headers,
            timeout=self.__request_timeout)

    def check_access_token(self):
        if self.__access_token is None:
            raise Exception('Error: Missing access_token.')
        self._refresh_if_expiring()
        response = self._get_user_info()
        # a 400 means the access token is no longer valid, so rotate it and retry once
        if response.status_code == 400 and self._refresh_enabled():
            self._refresh_access_token()
            response = self._get_user_info()

        if response.status_code != 200:
            raise Exception('Error status_code = %s', response.status_code)
        resp = response.json()
        error_code = resp.get('code')
        message = resp.get('message', 'Unknown Error occurred.')

        if error_code != 0: # `0` error code indicates successful request
            raise TikTokAdsClientError(message, response) # raise the exception with the message retrieved
        # if the check_access_token() succeeds, then check the account access with the account ids provided in config.
        if resp['message'] == 'OK':
            self.__verified = True
            headers = {
                "Access-Token": self.__access_token
            }
            params = {
                "advertiser_ids": json.dumps(self.__advertiser_id)
            }
            if self.__base_url_prefix == 'sandbox-ads':
                return True
            # Call the advertisers API with the account ids to check whether the accounts are valid or not.
            adv_response = self.get(path='advertiser/info/', headers=headers,
                                        params=params)
            return bool(adv_response.get('message') == 'OK')

    # Backoff the request after 5 minutes in case of 50000 error code
    @backoff.on_exception(backoff.constant,
                          (TikTokAdsClientError),
                          max_tries=3,
                          interval=300, # 5 minutes
                          giveup=lambda e: not should_retry(e),
                          jitter=None)
    @backoff.on_exception(backoff.expo,
                          requests.Timeout, # backoff for "Timeout" error
                          max_tries=MAX_TRIES,
                          factor=2)
    def request(self, method, url=None, path=None, **kwargs):
        token_retried = kwargs.pop('token_retried', False)
        original = (url, path, dict(kwargs))
        if not self.__verified:
            self.__verified = self.check_access_token()
        self._refresh_if_expiring()

        if not url and self.__base_url is None:
            self.__base_url = 'https://{}.tiktok.com/open_api/{}'.format(self.__base_url_prefix, ENDPOINT_VERSION)

        if not url and path:
            url = f'{self.__base_url}/{path}'
        else:
            url = f'{url}/{path}'

        if 'endpoint' in kwargs:
            endpoint = kwargs['endpoint']
            del kwargs['endpoint']
        else:
            endpoint = None

        if 'headers' not in kwargs:
            kwargs['headers'] = {}
        kwargs['headers']['Access-Token'] = self.__access_token
        kwargs['headers']['Accept'] = 'application/json'

        query = ''
        if 'params' in kwargs:
            query = '?' + urlencode(kwargs['params'])
            kwargs['params'] = {}

        if self.__user_agent:
            kwargs['headers']['User-Agent'] = self.__user_agent

        if method == 'POST':
            kwargs['headers']['Content-Type'] = 'application/json'

        with metrics.http_request_timer(endpoint) as timer:
            response = self.__session.request(method, url + query, timeout=self.__request_timeout, **kwargs)
            timer.tags[metrics.Tag.http_status_code] = response.status_code

        # a 400 means the access token is no longer valid, so rotate it and retry once
        if response.status_code == 400 and not token_retried and self._refresh_enabled():
            self._refresh_access_token()
            return self.request(method, original[0], original[1], token_retried=True, **original[2])

        if response.status_code == 403:
            try:
                request_id = response.json().get('request_id')
                if request_id:
                    LOGGER.error('TikTok API request_id: %s', request_id)
            except Exception:
                pass
            raise TikTokForbiddenError(
                f'HTTP-error-code: 403, Error: Forbidden - credentials lack access.', response
            )
        if response.status_code != 200:
            try:
                request_id = response.json().get('request_id')
                if request_id:
                    LOGGER.error('TikTok API request_id: %s', request_id)
            except Exception:
                pass
            raise Exception(f'Error code: {response.status_code}')

        try:
            json_response = response.json()
        except:
            json_response = {}
        error_code = json_response.get("code")
        message = json_response.get('message', 'Unknown Error occurred.')
        request_id = json_response.get('request_id')
        if "Service error:" in message:
            message = "Error encountered accessing the accounts with the given account ids. Kindly check your account ids."

        if error_code == 40002: # No permission / Authorization denied
            if request_id:
                LOGGER.error('TikTok API request_id: %s', request_id)
            raise TikTokForbiddenError(message, response)
        if error_code != 0: # `0` error code indicates successful request
            if request_id:
                LOGGER.error('TikTok API request_id: %s', request_id)
            raise TikTokAdsClientError(message, response) # raise the exception with the message retrieved
        return json_response

    def get(self, url=None, path=None, **kwargs):
        return self.request('GET', url=url, path=path, **kwargs)

    def post(self, url=None, path=None, **kwargs):
        return self.request('POST', url=url, path=path, **kwargs)
