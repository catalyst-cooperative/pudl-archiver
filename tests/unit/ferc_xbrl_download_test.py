"""Test that FERC XBRL archivers don't accept rejected requests as data.

FERC's servers intermittently respond with an HTTP 200 and an HTML "Request Rejected"
page in place of the requested RSS feed or taxonomy document. ``feedparser`` reports
such a page as a feed with no entries, which looks the same as a month without any
filings, so it has to be recognized and retried instead.
"""

import io
import zipfile
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import feedparser
import pytest

from pudl_archiver.archivers.ferc import xbrl

FIXTURES = Path(__file__).parents[1] / "fixtures" / "ferc_rss"
REAL_PARSE = feedparser.parse
"""``feedparser.parse()`` before any test replaces it."""

VALID_FEED = (FIXTURES / "2023-04.xml").read_bytes()
REJECTED = (FIXTURES / "request_rejected.html").read_bytes()

TAXONOMY_URL = "https://ecollection.ferc.gov/taxonomy/form1/2022-01-01/form/form1"
SCHEMA = b'<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"/>'
LINKBASE = b'<link:linkbase xmlns:link="http://www.xbrl.org/2003/linkbase"/>'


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


@pytest.mark.parametrize(
    ("name", "data"),
    [
        pytest.param("a.xsd", SCHEMA, id="schema"),
        pytest.param("a_lab.xml", LINKBASE, id="linkbase"),
        pytest.param("A.XSD", SCHEMA, id="uppercase-extension"),
        pytest.param("readme.txt", b"Not XML at all", id="other-type"),
    ],
)
def test_check_taxonomy_document_accepts_documents(name, data):
    xbrl._check_taxonomy_document(f"{TAXONOMY_URL}/{name}", data)


@pytest.mark.parametrize(
    ("name", "data"),
    [
        pytest.param("a.xsd", REJECTED, id="rejected-page-as-schema"),
        pytest.param("a_pre.xml", REJECTED, id="rejected-page-as-linkbase"),
        pytest.param(
            "a.xsd",
            b"<html><body>Request Rejected</body></html>",
            id="well-formed-html",
        ),
        pytest.param("a.xsd", b"", id="empty"),
        pytest.param("a.xsd", SCHEMA[:30], id="truncated"),
        pytest.param("a.xsd", LINKBASE, id="linkbase-as-schema"),
        pytest.param("a_pre.xml", SCHEMA, id="schema-as-linkbase"),
        pytest.param("a.html", REJECTED, id="rejected-page-as-other-type"),
    ],
)
def test_check_taxonomy_document_rejects_documents(name, data):
    with pytest.raises(xbrl.FercResponseError, match=name):
        xbrl._check_taxonomy_document(f"{TAXONOMY_URL}/{name}", data)


class FakeSession:
    """Respond to each request with the next (status, body), repeating the last."""

    def __init__(self, mocker, responses: list[tuple[int, bytes]]):
        self.mocker = mocker
        self.responses = list(responses)
        self.requested: list[str] = []

    def get(self, url: str, **kwargs):
        self.requested.append(url)
        status, body = (
            self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]
        )
        raise_for_status = kwargs.get("raise_for_status", False)
        mocker = self.mocker

        class Request:
            async def __aenter__(self):
                if raise_for_status and status >= 400:
                    raise aiohttp.ClientResponseError(
                        request_info=mocker.MagicMock(), history=(), status=status
                    )
                return SimpleNamespace(
                    content=SimpleNamespace(read=mocker.AsyncMock(return_value=body))
                )

            async def __aexit__(self, *_exc):
                return False

        return Request()


@pytest.fixture
def no_async_sleep(mocker):
    """Skip waiting between attempts to download documents."""
    return mocker.patch("pudl_archiver.utils.asyncio.sleep", new=mocker.AsyncMock())


@pytest.mark.asyncio
async def test_download_taxonomy_document_retries_bad_responses(mocker, no_async_sleep):
    url = f"{TAXONOMY_URL}/a.xsd"
    session = FakeSession(
        mocker, [(200, REJECTED), (503, b"Service Unavailable"), (200, SCHEMA)]
    )

    assert await xbrl._download_taxonomy_document(session, url) == SCHEMA

    assert session.requested == [url] * 3


@pytest.mark.asyncio
async def test_download_taxonomy_document_gives_up_on_rejected_responses(
    mocker, no_async_sleep
):
    session = FakeSession(mocker, [(200, REJECTED)])

    with pytest.raises(xbrl.FercResponseError, match="a.xsd"):
        await xbrl._download_taxonomy_document(session, f"{TAXONOMY_URL}/a.xsd")

    assert len(session.requested) == 7


@pytest.fixture
def fake_taxonomy(mocker):
    """Make Arelle load a taxonomy of two FERC documents and one from elsewhere."""
    documents = [
        f"{TAXONOMY_URL}/form-1_2022-01-01.xsd",
        f"{TAXONOMY_URL}/form-1_2022-01-01_pre.xml",
        "http://www.xbrl.org/2003/xbrl-instance-2003-12-31.xsd",
    ]
    mocker.patch.object(xbrl.Cntlr, "Cntlr")
    mocker.patch.object(xbrl.ModelManager, "initialize")
    mocker.patch.object(
        xbrl.ModelXbrl,
        "load",
        return_value=SimpleNamespace(
            urlDocs=dict.fromkeys(documents),
            urlUnloadableDocs={},
            close=mocker.Mock(),
        ),
    )
    return documents[0]


@pytest.mark.asyncio
async def test_archive_taxonomies_archives_ferc_documents(
    mocker, tmp_path, fake_taxonomy, no_async_sleep
):
    session = FakeSession(mocker, [(200, SCHEMA), (200, LINKBASE)])

    resource = await xbrl.archive_taxonomies(
        {fake_taxonomy}, xbrl.FercForm.FORM_1, tmp_path, session
    )

    assert resource.partitions["taxonomy_versions"] == ["form-1-2022-01-01.zip"]
    with zipfile.ZipFile(resource.local_path) as outer:
        inner = zipfile.ZipFile(io.BytesIO(outer.read("form-1-2022-01-01.zip")))
    assert sorted(inner.namelist()) == [
        "taxonomy/form1/2022-01-01/form/form1/form-1_2022-01-01.xsd",
        "taxonomy/form1/2022-01-01/form/form1/form-1_2022-01-01_pre.xml",
    ]
    assert not any("xbrl.org" in url for url in session.requested)


@pytest.mark.asyncio
async def test_archive_taxonomies_fails_on_rejected_documents(
    mocker, tmp_path, fake_taxonomy, no_async_sleep
):
    """A rejected request must not end up in the archive in place of the document."""
    session = FakeSession(mocker, [(200, SCHEMA), (200, REJECTED)])

    with pytest.raises(xbrl.FercResponseError, match="form-1_2022-01-01_pre.xml"):
        await xbrl.archive_taxonomies(
            {fake_taxonomy}, xbrl.FercForm.FORM_1, tmp_path, session
        )
