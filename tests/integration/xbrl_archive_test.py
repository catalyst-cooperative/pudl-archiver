"""Test generic FERC XBRL archive methods."""

import random
import zipfile
from pathlib import Path

import aiohttp
import feedparser
import pytest

from pudl_archiver.archivers.classes import ResourceInfo
from pudl_archiver.archivers.ferc import xbrl
from pudl_archiver.archivers.ferc.ferc1 import Ferc1Archiver
from pudl_archiver.frictionless import ZipLayout
from pudl_archiver.orchestrator import orchestrate_run
from pudl_archiver.utils import RunSettings

FIXTURES = Path(__file__).parents[1] / "fixtures" / "ferc_rss"
FEEDS = {
    "https://example.test/rss/2023-04": "2023-04.xml",
    "https://example.test/rss/2024-04": "2024-04.xml",
    "https://example.test/rss/2025-04": "2025-04.xml",
    "https://example.test/rss/empty": "empty.xml",
}
REAL_PARSE = feedparser.parse
"""``feedparser.parse()`` before any test replaces it."""


async def _download_filing_mock(
    filing: xbrl.FeedEntry,
    session: aiohttp.ClientSession,
) -> bytes:
    unique_hash = str(hash(filing.download_url))
    filing_data = (
        unique_hash
        + "\nhttps://ecollection.ferc.gov/taxonomy/form1/2022-01-01/form/form1/form-1_2022-01-01.xsd"
    )

    return filing_data.encode("utf-8")


async def archive_taxnomies_mock(
    taxonomies_referenced: set[str],
    form: xbrl.FercForm,
    output_dir: Path,
    session: aiohttp.ClientSession,
):
    archive_path = output_dir / f"ferc{form.as_int()}-xbrl-taxonomies.zip"
    taxonomies = []

    with zipfile.ZipFile(
        archive_path, "w", compression=zipfile.ZIP_DEFLATED
    ) as archive:
        for taxonomy in taxonomies_referenced:
            taxonomy_zip_name = xbrl._taxonomy_zip_name_from_url(taxonomy)
            taxonomies.append(taxonomy_zip_name)
            with archive.open(taxonomy_zip_name, mode="w") as taxonomy_zip:
                taxonomy_zip.write(taxonomy.encode("utf-8"))
    return ResourceInfo(
        local_path=archive_path,
        partitions={
            "taxonomy_versions": taxonomies,
            "data_format": "XBRL_TAXONOMY",
        },
        layout=ZipLayout(file_paths=taxonomies),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("rejected_first", [False, True])
async def test_archive_year_stability(mocker, tmp_path, rejected_first):
    """Test that running ``archive_year`` multiple times with identical filings produces stable archives.

    The RSS feeds are recorded rather than live, so that the test doesn't depend on
    FERC's servers. With ``rejected_first``, every feed is first answered with the
    "Request Rejected" page FERC intermittently returns, which must be retried rather
    than treated as a month without filings.
    """
    mocker.patch(
        "pudl_archiver.archivers.ferc.xbrl._download_filing",
        new=_download_filing_mock,
    )
    mocker.patch(
        "pudl_archiver.archivers.validate._validate_file_type",
        new=lambda _path, _required_for_run_success: True,
    )
    mocker.patch(
        "pudl_archiver.archivers.ferc.xbrl.archive_taxonomies",
        new=archive_taxnomies_mock,
    )

    # Return rss feeds in random order, as previously this would have caused the
    # Archives to look like they had changed when there were no substantive changes
    mocker.patch(
        "pudl_archiver.archivers.ferc.xbrl._get_rss_feeds",
        new=lambda: random.sample(list(FEEDS), len(FEEDS)),
    )
    mocker.patch.object(xbrl.time, "sleep")

    def parse_recorded_feed(url: str):
        if rejected_first and url not in rejected:
            rejected.add(url)
            return REAL_PARSE((FIXTURES / "request_rejected.html").read_bytes())
        return REAL_PARSE((FIXTURES / FEEDS[url]).read_bytes())

    rejected: set[str] = set()
    mocker.patch.object(xbrl.feedparser, "parse", side_effect=parse_recorded_feed)

    async with aiohttp.ClientSession() as session:
        # Run once
        summary, _ = await orchestrate_run(
            dataset="ferc1",
            archiver_factory=lambda prior_state: Ferc1Archiver(
                session,
                only_years=[2022, 2023, 2024],
                prior_state=prior_state,
            ),
            run_settings=RunSettings(
                initialize=True,
                auto_publish=True,
                depositor="fsspec",
                depositor_args={"deposition_path": str(tmp_path)},
            ),
            session=session,
        )

        # Each year has the two filings of its feed, and the metadata
        for year in [2022, 2023, 2024]:
            with zipfile.ZipFile(
                tmp_path / "published" / f"ferc1-xbrl-{year}.zip"
            ) as z:
                assert len(z.namelist()) == 3
        rejected.clear()

        # Run again and validate stability
        summary, _ = await orchestrate_run(
            dataset="ferc1",
            archiver_factory=lambda prior_state: Ferc1Archiver(
                session,
                only_years=[2022, 2023, 2024],
                prior_state=prior_state,
            ),
            run_settings=RunSettings(
                initialize=False,
                auto_publish=True,
                depositor="fsspec",
                depositor_args={"deposition_path": str(tmp_path)},
            ),
            session=session,
        )

        assert len(summary.file_changes) == 0
