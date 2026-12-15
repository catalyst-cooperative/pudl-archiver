"""Test that FERC XBRL archivers don't accept rejected requests as data.

FERC's servers intermittently respond with an HTTP 200 and an HTML "Request Rejected"
page in place of the requested RSS feed. ``feedparser`` reports such a page as a
feed with no entries, which looks the same as a month without any filings, so it has
to be recognized and retried instead.
"""

from pathlib import Path

import feedparser
import pytest

from pudl_archiver.archivers.ferc import xbrl

FIXTURES = Path(__file__).parents[1] / "fixtures" / "ferc_rss"
REAL_PARSE = feedparser.parse
"""``feedparser.parse()`` before any test replaces it."""

VALID_FEED = (FIXTURES / "2023-04.xml").read_bytes()
REJECTED = (FIXTURES / "request_rejected.html").read_bytes()


@pytest.fixture
def sleep(mocker):
    """Skip waiting between attempts to fetch feeds."""
    return mocker.patch.object(xbrl.time, "sleep")


@pytest.fixture
def fake_feeds(mocker):
    """Replace fetching feeds with canned responses, which are parsed for real.

    Call with the response bodies for each URL, in the order they are fetched. The
    last response is repeated if a URL is fetched more often. Returns the list of
    fetched URLs.
    """
    fetched: list[str] = []

    def install(responses: dict[str, list[bytes]]) -> list[str]:
        remaining = {url: list(bodies) for url, bodies in responses.items()}

        def parse(url):
            fetched.append(url)
            bodies = remaining[url]
            return REAL_PARSE(bodies.pop(0) if len(bodies) > 1 else bodies[0])

        mocker.patch.object(xbrl.feedparser, "parse", side_effect=parse)
        return fetched

    return install


def _parsed(body: bytes, **overrides) -> feedparser.FeedParserDict:
    return REAL_PARSE(body) | overrides


@pytest.mark.parametrize("name", ["2023-04.xml", "empty.xml"])
def test_check_feed_accepts_feeds_including_empty_ones(name):
    """A month without filings is a valid feed, not an error."""
    xbrl._check_feed("url", REAL_PARSE((FIXTURES / name).read_bytes()))


def test_check_feed_ignores_minor_problems():
    """Problems like a wrong encoding declaration don't affect the entries."""
    parsed = _parsed(
        VALID_FEED, bozo=1, bozo_exception=feedparser.CharacterEncodingOverride("x")
    )
    xbrl._check_feed("url", parsed)


@pytest.mark.parametrize(
    "parsed",
    [
        pytest.param(REAL_PARSE(REJECTED), id="request-rejected-page"),
        pytest.param(REAL_PARSE(b""), id="empty-response"),
        pytest.param(REAL_PARSE(b'{"not": "a feed"}'), id="json"),
        pytest.param(REAL_PARSE(VALID_FEED[:1500]), id="truncated-feed"),
        pytest.param(_parsed(VALID_FEED, status=503), id="http-error"),
    ],
)
def test_check_feed_rejects_responses_which_are_not_feeds(parsed):
    with pytest.raises(xbrl.FercResponseError, match="url"):
        xbrl._check_feed("url", parsed)


def test_parse_feed_retries_until_it_gets_a_feed(fake_feeds, sleep):
    fetched = fake_feeds({"url": [REJECTED, REJECTED, VALID_FEED]})

    parsed = xbrl._parse_feed("url")

    assert len(parsed.entries) == 3
    assert fetched == ["url"] * 3
    assert [call.args[0] for call in sleep.call_args_list] == [2, 4]


def test_parse_feed_gives_up_instead_of_returning_no_entries(fake_feeds, sleep):
    fetched = fake_feeds({"url": [REJECTED]})

    with pytest.raises(xbrl.FercResponseError, match="url"):
        xbrl._parse_feed("url")

    assert len(fetched) == xbrl.RSS_FEED_ATTEMPTS
    assert [call.args[0] for call in sleep.call_args_list] == [2, 4, 8, 16]


@pytest.fixture
def three_feeds(mocker):
    """Three feeds: Form 1 filings for 2022, for 2023, and a month without any."""
    urls = ["feed/2023-04", "feed/2024-04", "feed/empty"]
    mocker.patch.object(xbrl, "_get_rss_feeds", return_value=urls)
    return {
        "feed/2023-04": (FIXTURES / "2023-04.xml").read_bytes(),
        "feed/2024-04": (FIXTURES / "2024-04.xml").read_bytes(),
        "feed/empty": (FIXTURES / "empty.xml").read_bytes(),
    }


def _filings_per_year(indexed: xbrl.IndexedFilings) -> dict[int, int]:
    return {year: len(filings) for year, filings in indexed.filings_per_year.items()}


def test_index_available_entries_skips_other_forms_and_test_filings(
    fake_feeds, three_feeds
):
    fake_feeds({url: [body] for url, body in three_feeds.items()})

    indexed = xbrl.IndexedFilings.index_available_entries(xbrl.FercForm.FORM_1)

    assert _filings_per_year(indexed) == {2022: 2, 2023: 2}


def test_index_available_entries_recovers_from_rejected_feeds(
    fake_feeds, three_feeds, sleep
):
    """Rejected feeds don't leave their filings out of the index."""
    fake_feeds({url: [REJECTED, body] for url, body in three_feeds.items()})

    indexed = xbrl.IndexedFilings.index_available_entries(xbrl.FercForm.FORM_1)

    assert _filings_per_year(indexed) == {2022: 2, 2023: 2}
    assert sleep.call_count == 3


def test_index_available_entries_raises_if_a_feed_stays_rejected(
    fake_feeds, three_feeds, sleep
):
    responses = {url: [body] for url, body in three_feeds.items()}
    responses["feed/2024-04"] = [REJECTED]
    fake_feeds(responses)

    with pytest.raises(xbrl.FercResponseError, match="feed/2024-04"):
        xbrl.IndexedFilings.index_available_entries(xbrl.FercForm.FORM_1)
