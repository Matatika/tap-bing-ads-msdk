"""BingAds Authentication."""

from __future__ import annotations

import json

from singer_sdk.authenticators import OAuthAuthenticator, SingletonMeta
from typing_extensions import override


# The SingletonMeta metaclass makes your streams reuse the same authenticator instance.
# If this behaviour interferes with your use-case, you can remove the metaclass.
class BingAdsAuthenticator(OAuthAuthenticator, metaclass=SingletonMeta):
    """Authenticator class for BingAds."""

    def __init__(self, *, refresh_token: str, **kwargs) -> None:
        """Create a new authenticator.

        Args:
            refresh_token: OAuth 2.0 refresh token.
            kwargs: Keyword arguments for `OAuthAuthenticator`.
        """
        super().__init__(**kwargs)
        self.refresh_token = refresh_token

    @override
    @property
    def oauth_request_body(self):
        return {
            "grant_type": "refresh_token",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "refresh_token": self.refresh_token,
            "scope": self.oauth_scopes,
        }


class ProxyBingAdsAuthenticator(BingAdsAuthenticator):
    """Authenticator class for BingAds that refreshes through an OAuth proxy."""

    @override
    @property
    def oauth_request_body(self):
        return {
            "grant_type": "refresh_token",
            "refresh_token": self.refresh_token,
        }

    @override
    @property
    def oauth_request_payload(self):
        return json.dumps(self.oauth_request_body)
