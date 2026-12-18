"""Test how the FERC XBRL archiver loads and archives taxonomies.

Loading and validating a taxonomy is done by ``ferc_xbrl_extractor``, which tests that
against real Arelle. Here Arelle's loader is replaced, and we test what the archiver
does with its result.
"""

import logging
import zipfile

import pytest

from ferc_xbrl_extractor.arelle_interface import TaxonomyLoadError
from pudl_archiver import _make_session
from pudl_archiver.archivers.ferc import xbrl
from pudl_archiver.archivers.ferc.xbrl import _is_ferc_taxonomy_url
from pudl_archiver.utils import USER_AGENT

ENTRY = "https://ecollection.ferc.gov/taxonomy/form1/2022-01-01/form/form1/form-1_2022-01-01.xsd"


@pytest.mark.parametrize(
    "url,expected",
    [
        (ENTRY, True),
        ("https://ECOLLECTION.FERC.GOV/taxonomy/form1/x.xsd", True),
        ("https://ecollection.ferc.gov:443/taxonomy/form1/x.xsd", True),
        ("http://ecollection.ferc.gov/taxonomy/form1/x.xsd", False),
        ("https://ecollection.ferc.gov/api/rssfeed", False),
        ("https://evilferc.gov/taxonomy/form1/x.xsd", False),
        ("https://ecollection.ferc.gov.example.com/taxonomy/form1/x.xsd", False),
        ("https://user@evil.example/taxonomy/form1/x.xsd", False),
        ("http://www.xbrl.org/2003/xbrl-instance-2003-12-31.xsd", False),
        ("file:///taxonomy/form1/entry.xsd", False),
    ],
)
def test_is_ferc_taxonomy_url(url, expected):
    assert _is_ferc_taxonomy_url(url) is expected


class FakeTaxonomy:
    """Stand-in for a loaded taxonomy, listing the files that make it up."""

    def __init__(self, urls):
        self.urlDocs = dict.fromkeys(urls)
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.closed = True


VALID_SCHEMA = b'<xs:schema xmlns:xs="http://www.w3.org/2001/XMLSchema"/>'


def _session(mocker):
    """A session whose every request responds with a valid schema.

    ``session.get`` is called as ``async with session.get(url, ...) as response``.
    """
    response = mocker.Mock()
    response.content.read = mocker.AsyncMock(return_value=VALID_SCHEMA)
    request = mocker.MagicMock()
    request.__aenter__ = mocker.AsyncMock(return_value=response)
    request.__aexit__ = mocker.AsyncMock(return_value=False)
    return mocker.Mock(get=mocker.Mock(return_value=request))


@pytest.fixture(autouse=True)
def reload_from_archive(mocker):
    """Replace the check that the finished zip loads back from itself."""
    return mocker.patch.object(xbrl, "load_validated_taxonomy_from_archive")


@pytest.mark.asyncio
async def test_archive_taxonomies_archives_and_closes_the_taxonomy(
    mocker, tmp_path, reload_from_archive
):
    taxonomy = FakeTaxonomy([ENTRY])
    load = mocker.patch.object(xbrl, "load_validated_taxonomy", return_value=taxonomy)
    session = _session(mocker)

    resource = await xbrl.archive_taxonomies(
        {ENTRY}, xbrl.FercForm.FORM_1, tmp_path, session
    )

    load.assert_called_once_with(ENTRY, user_agent=USER_AGENT)
    session.get.assert_called_once_with(ENTRY, raise_for_status=True)
    assert taxonomy.closed
    with zipfile.ZipFile(resource.local_path) as archive:
        assert archive.namelist() == ["form-1-2022-01-01.zip"]
    # The finished taxonomy zip is loaded back from itself, by its path in the zip.
    reload_from_archive.assert_called_once()
    assert (
        str(reload_from_archive.call_args.args[1])
        == "taxonomy/form1/2022-01-01/form/form1/form-1_2022-01-01.xsd"
    )


@pytest.mark.asyncio
async def test_archive_taxonomies_fails_if_the_archived_zip_cannot_be_reloaded(
    mocker, tmp_path, reload_from_archive
):
    """A zip missing a document must fail the run rather than be archived."""
    mocker.patch.object(
        xbrl, "load_validated_taxonomy", return_value=FakeTaxonomy([ENTRY])
    )
    reload_from_archive.side_effect = TaxonomyLoadError("a file is missing")

    with pytest.raises(TaxonomyLoadError, match="a file is missing"):
        await xbrl.archive_taxonomies(
            {ENTRY}, xbrl.FercForm.FORM_1, tmp_path, _session(mocker)
        )


@pytest.mark.asyncio
async def test_archive_taxonomies_fails_if_the_taxonomy_cannot_be_loaded(
    mocker, tmp_path
):
    """The extractor has already retried, so a TaxonomyLoadError fails the run."""
    load = mocker.patch.object(
        xbrl, "load_validated_taxonomy", side_effect=TaxonomyLoadError("a file failed")
    )
    session = _session(mocker)

    with pytest.raises(TaxonomyLoadError, match="a file failed"):
        await xbrl.archive_taxonomies({ENTRY}, xbrl.FercForm.FORM_1, tmp_path, session)

    assert load.call_count == 1
    session.get.assert_not_called()


@pytest.mark.asyncio
async def test_archive_taxonomies_retries_a_file_missing_from_arelles_cache(
    mocker, tmp_path
):
    taxonomy = FakeTaxonomy([ENTRY])
    load = mocker.patch.object(
        xbrl,
        "load_validated_taxonomy",
        side_effect=[FileNotFoundError("cache"), taxonomy],
    )
    mocker.patch("pudl_archiver.utils.asyncio.sleep")

    await xbrl.archive_taxonomies(
        {ENTRY}, xbrl.FercForm.FORM_1, tmp_path, _session(mocker)
    )

    assert load.call_count == 2


@pytest.mark.asyncio
async def test_archive_taxonomies_skips_and_logs_files_from_other_hosts(
    mocker, tmp_path, caplog
):
    expected = "http://www.xbrl.org/2003/xbrl-instance-2003-12-31.xsd"
    unexpected = "https://evilferc.gov/taxonomy/form1/x.xsd"
    mocker.patch.object(
        xbrl,
        "load_validated_taxonomy",
        return_value=FakeTaxonomy([ENTRY, expected, unexpected]),
    )
    session = _session(mocker)

    with caplog.at_level(logging.WARNING):
        await xbrl.archive_taxonomies({ENTRY}, xbrl.FercForm.FORM_1, tmp_path, session)

    # Only FERC's own file is downloaded
    session.get.assert_called_once_with(ENTRY, raise_for_status=True)
    # A host we haven't seen before is logged; the usual XBRL hosts aren't
    assert unexpected in caplog.text
    assert expected not in caplog.text


@pytest.mark.asyncio
async def test_session_identifies_the_archiver():
    session = _make_session()
    try:
        assert session.headers["User-Agent"] == USER_AGENT
    finally:
        await session.close()
    assert "pudl@catalyst.coop" in USER_AGENT
