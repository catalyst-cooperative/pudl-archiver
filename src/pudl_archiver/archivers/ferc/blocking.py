"""Recognize when FERC's website is blocking us, rather than failing for some other reason.

FERC's servers sit behind a Cloudflare firewall, which sometimes serves automated
clients a "Just a moment..." challenge page (usually with HTTP status 403) in place of
the requested page. Older FERC firewall rules instead answer HTTP 200 with a
"Request Rejected" page. Either way what we see downstream is a confusing symptom: a
Playwright timeout waiting for a link, an Arelle ``FileNotLoadable``, or a schema which
isn't XML. These helpers name the real cause, so that it's obvious in the logs.

We do not try to get past the challenge. It is a decision by FERC to refuse automated
clients from that address, so the right response is to retry later or from elsewhere.
"""

from collections.abc import Mapping

CLOUDFLARE_CHALLENGE = 'a Cloudflare challenge page ("Just a moment...")'
FIREWALL_REJECTION = 'a firewall "Request Rejected" page'

_CLOUDFLARE_TEXT = ("just a moment...", "challenge-platform", "cf-chl", "cf_chl")
_REJECTION_TEXT = ("request rejected",)


class FercResponseError(RuntimeError):
    """Raised when FERC's servers return something other than what we asked for.

    FERC's servers intermittently respond with an HTTP 200 and an HTML page saying
    "Request Rejected" instead of the requested feed or document. Treating that as
    the data would silently drop filings or taxonomy files from an archive.
    """


class FercBlockedError(FercResponseError):
    """Raised when FERC's website refuses our request instead of serving the page.

    This is a kind of FercResponseError, so it is retried like one, but its message
    names the cause.
    """


def describe_block(
    *,
    status: int | None = None,
    headers: Mapping[str, str] | None = None,
    text: str = "",
) -> str | None:
    """Say what is blocking us, if the response looks like FERC's firewall.

    Args:
        status: HTTP status of the response, if known.
        headers: Response headers, if known. Looked up case-insensitively.
        text: The start of the response body, or a page title and content.

    Returns:
        A description of the block, or None if the response doesn't look like one.
    """
    lowered = {key.lower(): value for key, value in (headers or {}).items()}
    body = text.lower()
    # Cloudflare sets this header on every challenge it serves
    if lowered.get("cf-mitigated", "").lower() == "challenge":
        return CLOUDFLARE_CHALLENGE
    if any(marker in body for marker in _CLOUDFLARE_TEXT):
        return CLOUDFLARE_CHALLENGE
    if any(marker in body for marker in _REJECTION_TEXT):
        return FIREWALL_REJECTION
    if status == 403 and "cloudflare" in lowered.get("server", "").lower():
        return "an HTTP 403 from Cloudflare"
    return None


def blocked_message(url: str, reason: str) -> str:
    """Explain a block, for the exception and the log."""
    return (
        f"FERC's website is blocking automated requests: {url} responded with "
        f"{reason}. This isn't a problem with the data or the archiver. FERC "
        "may be refusing this address or network, so try again later, or from a "
        "different network. We deliberately don't try to bypass the challenge."
    )
