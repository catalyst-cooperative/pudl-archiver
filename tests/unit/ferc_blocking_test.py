"""Test recognizing when FERC's firewall is blocking us."""

import aiohttp
import pytest
from playwright.async_api import Error as PlaywrightError

from pudl_archiver.archivers.ferc import ferc_online_helpers, xbrl
from pudl_archiver.archivers.ferc.blocking import (
    CLOUDFLARE_CHALLENGE,
    FIREWALL_REJECTION,
    FercBlockedError,
    blocked_message,
    describe_block,
)

CHALLENGE_HTML = "<html><head><title>Just a moment...</title></head></html>"
URL = "https://forms.ferc.gov/"


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        ({"headers": {"CF-Mitigated": "challenge"}}, CLOUDFLARE_CHALLENGE),
        ({"text": CHALLENGE_HTML}, CLOUDFLARE_CHALLENGE),
        (
            {"text": "<script src='/cdn-cgi/challenge-platform/x'>"},
            CLOUDFLARE_CHALLENGE,
        ),
        ({"text": "<html>Request Rejected</html>"}, FIREWALL_REJECTION),
        (
            {"status": 403, "headers": {"Server": "cloudflare"}},
            "an HTTP 403 from Cloudflare",
        ),
        ({"status": 403}, None),
        ({"status": 200, "text": "<xs:schema/>"}, None),
        ({}, None),
    ],
)
def test_describe_block(kwargs, expected):
    assert describe_block(**kwargs) == expected


def test_blocked_message_names_the_cause_and_does_not_suggest_evasion():
    message = blocked_message(URL, CLOUDFLARE_CHALLENGE)
    assert "blocking automated requests" in message
    assert "Cloudflare" in message
    assert URL in message


def test_taxonomy_document_check_reports_a_cloudflare_challenge():
    with pytest.raises(FercBlockedError, match="Cloudflare"):
        xbrl._check_taxonomy_document(
            "https://ecollection.ferc.gov/x.xsd", CHALLENGE_HTML.encode()
        )


@pytest.mark.asyncio
async def test_taxonomy_download_reports_a_403_challenge(mocker):
    error = aiohttp.ClientResponseError(
        request_info=mocker.MagicMock(),
        history=(),
        status=403,
        headers={"cf-mitigated": "challenge"},  # type: ignore[arg-type]
    )
    request = mocker.MagicMock()
    request.__aenter__ = mocker.AsyncMock(side_effect=error)
    request.__aexit__ = mocker.AsyncMock(return_value=False)
    session = mocker.Mock(get=mocker.Mock(return_value=request))

    with pytest.raises(FercBlockedError, match="Cloudflare"):
        await xbrl._fetch_taxonomy_document(
            session, "https://ecollection.ferc.gov/x.xsd"
        )


def test_feed_check_reports_a_cloudflare_challenge():
    parsed = {"status": 403, "headers": {"cf-mitigated": "challenge"}}
    with pytest.raises(FercBlockedError, match="Cloudflare"):
        xbrl._check_feed("https://ecollection.ferc.gov/api/rssfeed", parsed)  # type: ignore[arg-type]


def _page(mocker, title, content="", url=URL):
    return mocker.Mock(
        url=url,
        title=mocker.AsyncMock(return_value=title),
        content=mocker.AsyncMock(return_value=content),
    )


@pytest.mark.asyncio
async def test_playwright_page_showing_a_challenge_is_reported(mocker):
    page = _page(mocker, "Just a moment...", "<html>Enable JavaScript</html>")
    with pytest.raises(FercBlockedError, match="Cloudflare"):
        await ferc_online_helpers._raise_if_blocked(page)


@pytest.mark.asyncio
async def test_playwright_ordinary_page_is_not_reported(mocker):
    page = _page(mocker, "FERC Forms Online", "<html>Form 1 Data</html>")
    await ferc_online_helpers._raise_if_blocked(page)


@pytest.mark.asyncio
async def test_playwright_unreadable_page_is_not_reported(mocker):
    page = _page(mocker, "")
    page.title.side_effect = PlaywrightError("page closed")
    await ferc_online_helpers._raise_if_blocked(page)
