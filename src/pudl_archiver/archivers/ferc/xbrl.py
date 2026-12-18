"""A command line interface (CLI) to archive data from an RSS feed."""

import asyncio
import datetime
import io
import json
import logging
import re
import time
import zipfile
from collections import defaultdict
from collections.abc import Callable
from enum import Enum
from pathlib import Path
from typing import Annotated
from urllib.parse import urlparse, urlsplit
from xml.etree import ElementTree as Et
from zipfile import ZIP_DEFLATED

import aiohttp
import feedparser
from arelle import Cntlr, ModelManager, ModelXbrl
from dateutil import rrule
from pydantic import BaseModel, Field, HttpUrl, model_validator
from tqdm import tqdm

from pudl_archiver.archivers.classes import ResourceInfo
from pudl_archiver.frictionless import ZipLayout
from pudl_archiver.utils import add_to_archive_stable_hash, retry_async

logger = logging.getLogger(f"catalystcoop.{__name__}")

XBRL_LINK_PATTERN = re.compile(r'href="(.+\.(xml|xbrl))">(.+(xml|xbrl))<')
"""Regex pattern to extrac link to XBRL filing from inline html contained in RSS feed."""

TAXONOMY_URL_PATTERN = re.compile(
    r"https://ecollection\.ferc\.gov/taxonomy/form\d{1,3}/\d{4}-\d{2}-\d{2}/form/form\d{1,3}/(form-\d{1,3}_\d{4}-\d{2}-\d{2}).xsd"
)
"""Regex pattern to extract taxonomies from XBRL filings."""

BASE_RSS_URL = "https://ecollection.ferc.gov/api/rssfeed"
"""URL to latest RSS feed.
The most recent 650 filings will be contained in this feed. All older filings can
be found in month specific feeds that can be retrieved by appending a query string
to this URL to specify the month and year desired.
"""

Year = Annotated[int, Field(ge=1994, le=datetime.datetime.now(tz=datetime.UTC).year)]
"""Constrained pydantic integer type with all years containing XBRL data."""

RSS_FEED_ATTEMPTS = 5
"""How many times to try fetching an RSS feed before giving up."""

RSS_FEED_RETRY_BASE_S = 2
"""Seconds to wait before retrying an RSS feed, doubling after each failure."""

SCHEMA_ROOT = "{http://www.w3.org/2001/XMLSchema}schema"
"""Root element of an XML schema (``.xsd``) document."""

LINKBASE_ROOT = "{http://www.xbrl.org/2003/linkbase}linkbase"
"""Root element of an XBRL linkbase (``.xml``) document."""


class FercResponseError(RuntimeError):
    """Raised when FERC's servers return something other than what we asked for.

    FERC's servers intermittently respond with an HTTP 200 and an HTML page saying
    "Request Rejected" instead of the requested feed or document. Treating that as
    the data would silently drop filings or taxonomy files from an archive.
    """


def _check_feed(url: str, parsed: feedparser.FeedParserDict) -> None:
    """Raise FercResponseError unless ``parsed`` is the RSS feed at ``url``.

    ``feedparser.parse()`` never raises for a failed request or a response which
    isn't a feed. It returns zero entries instead, which we couldn't tell apart from
    a month without filings. A real feed has a recognized format ``version`` even
    if it's empty.
    """
    status = parsed.get("status")
    if status is not None and status >= 400:
        raise FercResponseError(f"{url} responded with HTTP status {status}.")
    problem = parsed.get("bozo_exception") if parsed.get("bozo") else None
    # Minor problems like a mismatched encoding declaration don't affect the entries
    minor = isinstance(problem, feedparser.exceptions.ThingsNobodyCaresAboutButMe)
    if not parsed.get("version") or (problem is not None and not minor):
        raise FercResponseError(
            f"{url} did not respond with a valid RSS feed ({problem!r}). Possibly "
            "FERC's servers rejected the request and returned an HTML page."
        )


def _parse_feed(
    url: str,
    attempts: int = RSS_FEED_ATTEMPTS,
    retry_base_s: float = RSS_FEED_RETRY_BASE_S,
) -> feedparser.FeedParserDict:
    """Fetch and parse an RSS feed, retrying if FERC doesn't return a valid feed.

    Args:
        url: URL of the feed.
        attempts: How many times to try before giving up.
        retry_base_s: Seconds to wait before the first retry, doubling each time.

    Raises:
        FercResponseError: If none of the attempts returned a valid feed.
    """
    for attempt in range(1, attempts + 1):
        parsed = feedparser.parse(url)
        try:
            _check_feed(url, parsed)
        except FercResponseError as error:
            if attempt == attempts:
                raise
            delay = retry_base_s * 2 ** (attempt - 1)
            logger.warning(f"Try #{attempt} failed, retrying in {delay}s: {error}")
            # Indexing is synchronous, and already blocks while feedparser fetches
            time.sleep(delay)
        else:
            return parsed
    raise AssertionError("unreachable: attempts is at least 1")  # pragma: no cover


def _get_rss_feeds() -> list[str]:
    """Return all FERC RSS feeds."""
    # The first month with available filings is October, 2021
    feed_start_date = datetime.datetime(2021, 10, 1, tzinfo=datetime.UTC)

    # Get the last day of the previous month at the time of running
    feed_end_date = datetime.datetime.now(tz=datetime.UTC).replace(
        day=1
    ) - datetime.timedelta(days=1)

    # Get a list of all available month specific feeds
    rss_feeds = [
        f"{BASE_RSS_URL}?month={dt.month}&year={dt.year}"
        for dt in rrule.rrule(
            rrule.MONTHLY, dtstart=feed_start_date, until=feed_end_date
        )
    ]
    # Append feed with latest filings
    rss_feeds.append(BASE_RSS_URL)
    return rss_feeds


class FercForm(Enum):
    """Enum containing all supported FERC forms."""

    FORM_1 = "Form 1"
    FORM_2 = "Form 2"
    FORM_6 = "Form 6"
    FORM_60 = "Form 60"
    FORM_714 = "Form 714"

    def as_int(self):
        """Convert form to an integer for creating formatted strings."""
        match self:
            case FercForm.FORM_1:
                return 1
            case FercForm.FORM_2:
                return 2
            case FercForm.FORM_6:
                return 6
            case FercForm.FORM_60:
                return 60
            case FercForm.FORM_714:
                return 714

    @classmethod
    def from_int(cls, form_number: int) -> FercForm:
        """Create form from an integer."""
        if form_number not in [1, 2, 6, 60, 714]:
            raise ValueError(f"{form_number} is not a valid FERC form number")

        return cls(f"Form {form_number}")


class FeedEntry(BaseModel):
    """This is a pydantic model to wrap a parsed entry from the RSS feed.

    This model does not include all fields available in the feed, but everything
    necessary for the scraping/archiving process.
    """

    title: str
    download_url: HttpUrl
    published_parsed: datetime.datetime
    ferc_formname: FercForm
    ferc_year: Year
    ferc_period: str

    @model_validator(mode="before")
    @classmethod
    def extract_url_timestamp(cls, entry: dict):
        """Get download URL from inline html in feed entry and parse timestamp."""
        # Get download URL
        link = XBRL_LINK_PATTERN.search(entry["summary_detail"]["value"])
        entry["download_url"] = link.group(1)

        # Get published datetime
        entry["published_parsed"] = datetime.datetime.strptime(
            entry["published"], "%a, %d %b %Y %X %z"
        ).astimezone(datetime.UTC)
        return entry

    def __hash__(self):
        """Implement hash so FeedEntry can be used in a set."""
        return hash(f"{self.download_url}")

    def __eq__(self, other: FeedEntry):
        """Implement eq so FeedEntry can be used in a set."""
        return self.download_url == other.download_url


class IndexedFilings(BaseModel):
    """Parse FERC provided RSS feeds and extract metadata for all filings for a specific form number."""

    filings_per_year: dict[Year, set[FeedEntry]]

    @classmethod
    def index_available_entries(cls, form: FercForm) -> IndexedFilings:
        """Parse all RSS feeds and index the available filings by Form number and year.

        FERC provides an RSS feed for accessing XBRL filings. However, primary RSS feed
        only contains the latest 650 filings. To access earlier filings, they also
        provide month specific feeds that contain all filings submitted for a specific
        month.

        Returns:
            Dictionary mapping a year to all available filings for that year.
        """
        rss_feeds = _get_rss_feeds()
        indexed_filings = defaultdict(set)

        # Loop through all feeds and index available filings
        logger.info("Indexing filings available in all RSS feeds")
        for feed in rss_feeds:
            logger.info(f"Parsing RSS feed: {feed}")
            parsed_feed = _parse_feed(feed)

            for entry in parsed_feed.entries:
                # Validate FERC form name
                if entry["ferc_formname"] != form.value:
                    continue

                # There are a number of test filings in the feed. Skip these
                if "Test" in entry["title"]:
                    continue

                parsed_entry = FeedEntry(**entry)

                # Get filings specific to FERC form and append new filing
                indexed_filings[parsed_entry.ferc_year].add(parsed_entry)

        # Sort filings by download URL for determenistic ordering
        return IndexedFilings(
            filings_per_year={
                year: sorted(year_filings, key=lambda f: f.download_url)
                for year, year_filings in indexed_filings.items()
            }
        )


def _taxonomy_zip_name_from_url(url: str) -> str:
    if not (match := TAXONOMY_URL_PATTERN.match(url)):
        raise RuntimeError(f"{url} does not appear to be a taxonomy url.")
    return f"{match.group(1).replace('_', '-')}.zip"


class FilingMetadata(BaseModel):
    """Combines RSS feed metadata with taxonomy referenced in filing."""

    filename: str
    rss_metadata: FeedEntry
    taxonomy_url: str
    taxonomy_zip_name: str

    @classmethod
    def from_rss_metadata(
        cls, rss_metadata: FeedEntry, filename: str, filing_data: bytes
    ) -> FilingMetadata:
        """Construct metadata from RSS feed and filing data to extract taxonomy URL."""
        if not (match := TAXONOMY_URL_PATTERN.search(filing_data.decode().lower())):
            raise RuntimeError(
                f"Couldn't find taxonomy for filing {rss_metadata.download_url}"
            )

        taxonomy_url = match.group(0)
        return cls(
            filename=filename,
            rss_metadata=rss_metadata,
            taxonomy_url=taxonomy_url,
            taxonomy_zip_name=_taxonomy_zip_name_from_url(taxonomy_url),
        )


FERC_TAXONOMY_HOST = "ecollection.ferc.gov"
"""The host that serves every FERC XBRL taxonomy file."""

EXPECTED_NON_FERC_HOSTS = frozenset({"www.xbrl.org", "xbrl.fasb.org"})
"""Hosts of the generic XBRL files that FERC taxonomies reference, which we don't archive.

A search of every FERC taxonomy found files from only these hosts besides FERC's own. Any
other host is logged, in case FERC starts referencing files from somewhere new.
"""


def _is_ferc_taxonomy_url(url: str) -> bool:
    """Whether a URL points to a file in one of FERC's own taxonomies.

    Checks the scheme, the exact host and the path, so that e.g. ``evilferc.gov`` or
    ``ferc.gov.example.com`` don't match but ``ECOLLECTION.FERC.GOV`` does
    (``urlsplit`` lowercases the hostname and drops any port or user info).
    """
    parts = urlsplit(url)
    return (
        parts.scheme == "https"
        and parts.hostname == FERC_TAXONOMY_HOST
        and parts.path.startswith("/taxonomy/")
    )


def _log_unexpected_host(url: str) -> None:
    """Log a skipped taxonomy file whose host we haven't seen before."""
    host = urlsplit(url).hostname
    if host not in EXPECTED_NON_FERC_HOSTS:
        logger.warning(f"Skipping taxonomy file from an unexpected host: {url}")


class TaxonomyLoadError(RuntimeError):
    """Arelle could not load every FERC file that makes up a taxonomy."""


class LoadedTaxonomy:
    """A taxonomy loaded by Arelle, with the controller that loaded it.

    Use as a context manager, so that the model and controller are both closed (and the
    controller's log handler removed) once the taxonomy has been archived.
    """

    def __init__(self, cntlr: Cntlr.Cntlr, model: ModelXbrl.ModelXbrl):
        """Hold the controller and the taxonomy model it loaded."""
        self.cntlr = cntlr
        self.model = model

    def close(self) -> None:
        """Close the taxonomy model, then the controller and its log handler."""
        try:
            self.model.close()
        finally:
            self.cntlr.close()

    def __enter__(self) -> ModelXbrl.ModelXbrl:
        """Return the taxonomy model."""
        return self.model

    def __exit__(self, *exc_info) -> None:
        """Close the model and controller."""
        self.close()


def _load_taxonomy(taxonomy_entry_point: str) -> LoadedTaxonomy:
    """Use Arelle to load a taxonomy, and every file it references.

    When Arelle can't load one of the files that make up a taxonomy (e.g. because a
    download failed), it logs a ``FileNotLoadable`` error and carries on without it,
    rather than raising. The taxonomy would then be archived with that file silently
    missing, so raise instead, which lets the caller retry. Only FERC's own files count:
    the generic XBRL files a taxonomy references from other hosts aren't archived.

    Every failure is retried, because we can't reliably tell a file that is missing for
    good from a transient refusal. As of November 2026, FERC's server answers a GET for a
    missing taxonomy file with HTTP 400 and the body ``{"reason":"File Not Found."}``
    (not 404), it reportedly also uses 400 rather than 429 when rate-limiting, and a HEAD
    request for a missing file returns 200. So neither a status code nor a HEAD probe
    distinguishes the two; only the body of a GET would, and Arelle doesn't expose it.
    A missing file therefore fails the run once the retries are used up.

    Each attempt uses its own controller. If the taxonomy can't be loaded, the model
    and controller are closed before raising, so failed attempts don't accumulate open
    models or log handlers.

    Args:
        taxonomy_entry_point: URL of the file that is the entry point to the taxonomy.
    """
    cntlr = Cntlr.Cntlr()
    cntlr.startLogging(logFileName="logToPrint")
    loaded = None
    try:
        model_manager = ModelManager.initialize(cntlr)
        loaded = LoadedTaxonomy(
            cntlr, ModelXbrl.load(model_manager, taxonomy_entry_point)
        )
        # Arelle maps each file it had trouble with to whether it was blocked from loading
        unloadable = sorted(
            url
            for url, blocked in loaded.model.urlUnloadableDocs.items()
            if blocked and _is_ferc_taxonomy_url(url)
        )
        if unloadable:
            raise TaxonomyLoadError(
                f"Arelle could not load {len(unloadable)} file(s) of the taxonomy "
                f"{taxonomy_entry_point}: {', '.join(unloadable)}"
            )
    except BaseException:
        if loaded is not None:
            loaded.close()
        else:
            cntlr.close()
        raise
    return loaded


def _check_taxonomy_document(url: str, data: bytes) -> None:
    """Raise FercResponseError unless ``data`` is the taxonomy document at ``url``.

    Schemas and linkbases must be complete XML documents with the matching root
    element. HTML can be well-formed XML, so that has to be checked too. Other types
    of document just can't look like an HTML page.
    """
    expected_root = {".xsd": SCHEMA_ROOT, ".xml": LINKBASE_ROOT}.get(
        Path(urlparse(url).path).suffix.lower()
    )
    if expected_root is None:
        if b"<html" in data[:1024].lower():
            raise FercResponseError(f"{url} responded with an HTML page.")
        return
    try:
        root = Et.fromstring(data)  # noqa: S314
    except Et.ParseError as error:
        raise FercResponseError(
            f"{url} did not respond with a complete XML document ({error}). Possibly "
            "FERC's servers rejected the request and returned an HTML page."
        ) from error
    if root.tag != expected_root:
        raise FercResponseError(
            f"{url} responded with a document with root element {root.tag}, "
            f"but {expected_root} was expected."
        )


async def _fetch_taxonomy_document(session: aiohttp.ClientSession, url: str) -> bytes:
    """Download and check a single taxonomy document, without retrying."""
    async with session.get(url, raise_for_status=True) as response:
        data = await response.content.read()
    _check_taxonomy_document(url, data)
    return data


async def _download_taxonomy_document(
    session: aiohttp.ClientSession, url: str
) -> bytes:
    """Download a taxonomy document, retrying if FERC doesn't return a valid one."""
    return await retry_async(
        _fetch_taxonomy_document,
        args=[session, url],
        retry_on=(aiohttp.ClientError, asyncio.TimeoutError, FercResponseError),
    )


async def archive_taxonomies(
    taxonomies_referenced: set[str],
    form: FercForm,
    output_dir: Path,
    session: aiohttp.ClientSession,
):
    """Download taxonomy and archive all files that comprise the taxonomy.

    XBRL taxonomies are made up of many different files. Each taxonomy has a single
    file/URL that serves as the entry point to the taxonomy, which will point to those
    other files. FERC does distribute archives of each taxonomy, which can be found here:
    https://ecollection.ferc.gov/taxonomyHistory. This, however, is not easy to
    access programmatically, so this function will download and archive the
    taxonomies manually. To do this, it uses Arelle to first parse the taxonomy.
    Arelle can then provide a list of URL's pointing to all files that make up the
    taxonomy.

    Args:
        taxonomies_referenced: List of all taxonomies referenced by filings for year.
        form: Ferc form number.
        output_dir: Directory to save archived filings in.
        session: Async http client session.
    """
    taxonomy_versions = []
    archive_path = output_dir / f"ferc{form.as_int()}-xbrl-taxonomies.zip"
    with zipfile.ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
        for taxonomy_entry_point in sorted(taxonomies_referenced):
            logger.info(f"Archiving {taxonomy_entry_point}.")

            # Use Arelle to parse taxonomy
            loaded = await retry_async(
                asyncio.to_thread,
                args=[_load_taxonomy, taxonomy_entry_point],
                retry_on=(FileNotFoundError, FileExistsError, TaxonomyLoadError),
            )

            # Loop through all files and save to appropriate location in archive
            archive_files = set()
            taxonomy_buffer = io.BytesIO()
            with (
                loaded as taxonomy,
                zipfile.ZipFile(
                    taxonomy_buffer, "w", compression=ZIP_DEFLATED
                ) as taxonomy_archive,
            ):
                for url in taxonomy.urlDocs:
                    url_parsed = urlparse(url)

                    # Skip the generic XML/XBRL files the taxonomy references
                    if not _is_ferc_taxonomy_url(url):
                        _log_unexpected_host(url)
                        continue

                    # Download file, making sure it isn't an error page
                    response_bytes = await _download_taxonomy_document(session, url)
                    path = Path(url_parsed.path).relative_to("/")
                    archive_files.add(path)

                    add_to_archive_stable_hash(
                        archive=taxonomy_archive,
                        filename=str(path),
                        data=response_bytes,
                    )

            taxonomy_zip_name = _taxonomy_zip_name_from_url(taxonomy_entry_point)
            taxonomy_versions.append(taxonomy_zip_name)
            add_to_archive_stable_hash(
                archive=archive,
                filename=taxonomy_zip_name,
                data=taxonomy_buffer.getvalue(),
            )

    return ResourceInfo(
        local_path=archive_path,
        partitions={
            "taxonomy_versions": taxonomy_versions,
            "data_format": "XBRL_TAXONOMY",
        },
        layout=ZipLayout(file_paths=taxonomy_versions),
    )


async def _download_filing(
    filing: FeedEntry,
    session: aiohttp.ClientSession,
) -> bytes:
    """Download a single filing."""
    # Download filing
    response = await retry_async(
        session.get,
        args=[str(filing.download_url)],
        kwargs={"raise_for_status": True},
    )
    return await retry_async(response.content.read)


async def _download_filings(
    archive: zipfile.ZipFile,
    year: Year,
    filings: set[FeedEntry],
    form: FercForm,
    session: aiohttp.ClientSession,
):
    """Download all filings for a single year/form.

    Args:
        archive: ZipFile to write filings to.
        year: Year to archive.
        filings: Set of filings indexed from RSS feed.
        form: Ferc form.
        session: Async http client session.
    """
    metadata = defaultdict(list)
    for filing in tqdm(
        sorted(filings, key=lambda f: f.download_url),
        desc=f"FERC {form.value} {year} XBRL",
    ):
        # Download filing
        response_bytes = await _download_filing(filing, session)

        # Write to zipfile
        filename = f"{filing.title}_form{filing.ferc_formname.as_int()}_{filing.ferc_period}_{round(filing.published_parsed.timestamp())}.xbrl".replace(
            " ", "_"
        )
        filing_name = f"{filing.title}{filing.ferc_period}"
        filing_metadata = FilingMetadata.from_rss_metadata(
            filing, filename, response_bytes
        )
        metadata[filing_name].append(filing_metadata.model_dump())

        add_to_archive_stable_hash(
            archive=archive, filename=filename, data=response_bytes
        )
    return {
        filename: sorted(
            metadata[filename],
            key=lambda filing: filing["rss_metadata"]["download_url"],
        )
        for filename in sorted(metadata)
    }


async def archive_year(
    year: Year,
    filings: set[FeedEntry],
    form: FercForm,
    output_dir: Path,
    session: aiohttp.ClientSession,
) -> tuple[Path, set[str]]:
    """Archive a single year of data for a desired form.

    Args:
        year: Year to archive.
        filings: Set of filings indexed from RSS feed.
        form: Ferc form.
        output_dir: Directory to save archived filings in.
        session: Async http client session.
    """
    # Get form number as integer
    form_number = form.as_int()

    archive_path = output_dir / f"ferc{form_number}-xbrl-{year}.zip"

    with zipfile.ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
        metadata = await _download_filings(archive, year, filings, form, session)

        # Save snapshot of RSS feed
        logger.info("Writing rss feed metadata to archive.")
        add_to_archive_stable_hash(
            archive=archive,
            filename="rssfeed",
            data=json.dumps(
                metadata,
                default=str,
                indent=2,
            ).encode("utf-8"),
        )

    logger.info(f"Finished scraping ferc{form_number}-{year}.")

    # Extract list of files in archive and list of taxonomies referenced by filings
    files_in_zip = ["rssfeed"] + [
        filing_metadata["filename"]
        for filing_list in metadata.values()
        for filing_metadata in filing_list
    ]
    taxonomies_referenced = {
        filing_metadata["taxonomy_url"]
        for filing_list in metadata.values()
        for filing_metadata in filing_list
    }

    return ResourceInfo(
        local_path=archive_path,
        partitions={
            "year": year,
            "data_format": "XBRL",
            "taxonomies_referenced": list(taxonomies_referenced),
        },
        layout=ZipLayout(file_paths=files_in_zip),
    )


async def archive_xbrl_for_form(
    form: FercForm,
    output_dir: Path,
    valid_year: Callable[[int], bool],
    session: aiohttp.ClientSession,
) -> list[ResourceInfo]:
    """Archive all XBRL filings and taxonomies for specified FERC form."""
    indexed_filings = IndexedFilings.index_available_entries(form)
    filing_resources = []
    for year, filings in indexed_filings.filings_per_year.items():
        if not valid_year(year):
            continue

        filing_resources.append(
            await archive_year(year, filings, form, output_dir, session)
        )

    taxonomies_referenced = {
        taxonomy
        for resource in filing_resources
        for taxonomy in resource.partitions["taxonomies_referenced"]
    }
    taxonomy_resource = await archive_taxonomies(
        taxonomies_referenced, form, output_dir, session
    )

    return [*filing_resources, taxonomy_resource]
