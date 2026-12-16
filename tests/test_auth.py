"""Tests for the OAuth token refresh."""

import json
from urllib.parse import parse_qs

import responses

from tap_bing_ads.tap import TapBingAds

PROXY_URL = "https://proxy.example.com/api/tokens/oauth2-microsoft/token"
MICROSOFT_TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"  # noqa: S105
ACCOUNTS_INFO_URL = (
    "https://clientcenter.api.bingads.microsoft.com"
    "/CustomerManagement/v13/AccountsInfo/Query"
)


def _request_accounts_info(oauth_credentials: dict):
    tap = TapBingAds(
        config={
            "oauth_credentials": oauth_credentials,
            "developer_token": "developer-token",
            "customer_id": 123,
        },
        setup_mapper=False,
    )

    responses.post(ACCOUNTS_INFO_URL, json={"AccountsInfo": [{"Id": 1}]})
    list(tap.streams["_account_info"].request_records(context=None))

    token_request, api_request = responses.calls
    return token_request.request, api_request.request


@responses.activate
def test_proxy_refresh():
    """Refresh the access token through the proxy, with no client credentials."""
    responses.post(PROXY_URL, json={"access_token": "proxy-token", "expires_in": 3600})

    token_request, api_request = _request_accounts_info(
        {
            "refresh_proxy_url": PROXY_URL,
            "refresh_proxy_url_auth": "Bearer proxy-auth",
            "refresh_token": "refresh-token",
            # the platform also sends the tokens and the OAuth app settings
            "access_token": "expired-token",
            "authorization_url": "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
            "scope": "openid offline_access https://ads.microsoft.com/msads.manage",
        }
    )

    assert token_request.url == PROXY_URL
    assert token_request.headers["Authorization"] == "Bearer proxy-auth"
    assert token_request.headers["Content-Type"] == "application/json"
    assert json.loads(token_request.body) == {
        "grant_type": "refresh_token",
        "refresh_token": "refresh-token",
    }
    assert api_request.headers["Authorization"] == "Bearer proxy-token"


@responses.activate
def test_client_credentials_refresh():
    """Refresh the access token from Microsoft with the client credentials."""
    responses.post(
        MICROSOFT_TOKEN_URL,
        json={"access_token": "microsoft-token", "expires_in": 3600},
    )

    token_request, api_request = _request_accounts_info(
        {
            "client_id": "client-id",
            "client_secret": "client-secret",
            "refresh_token": "refresh-token",
        }
    )

    assert token_request.url == MICROSOFT_TOKEN_URL
    assert parse_qs(token_request.body) == {
        "grant_type": ["refresh_token"],
        "client_id": ["client-id"],
        "client_secret": ["client-secret"],
        "refresh_token": ["refresh-token"],
        "scope": ["https://ads.microsoft.com/msads.manage"],
    }
    assert api_request.headers["Authorization"] == "Bearer microsoft-token"
