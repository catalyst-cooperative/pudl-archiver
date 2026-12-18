"""Integration test for downloading files over the network."""

import io

import pytest
import requests
from aiohttp import ClientSession

from pudl_archiver.archivers.classes import AbstractDatasetArchiver, ArchiveAwaitable


class MockArchiver(AbstractDatasetArchiver):
    """Archiver with no resources, for testing the base class."""

    name = "test_archiver"

    async def get_resources(self) -> ArchiveAwaitable:
        """Create no resources."""


def _ground_truth_download(url: str) -> bytes:
    return requests.get(url, timeout=1000).content


@pytest.mark.asyncio
async def test_download_file(tmp_path):
    """Test download_file.

    Tests that expected data is written to file on disk or in memory. We use Catalyst's
    README.md file to ensure that downloads produce the same content as a direct GET.
    """
    url = "https://raw.githubusercontent.com/catalyst-cooperative/pudl-archiver/main/README.md"
    file_content = _ground_truth_download(url)

    archiver = MockArchiver(session=None)

    async with ClientSession() as session:
        archiver.session = session
        file = io.BytesIO()

        # Call method
        await archiver.download_file(url, file)
        assert file.getvalue() == file_content

        # Rerun with path to file
        file_path = tmp_path / "test"
        await archiver.download_file(url, file_path)
        assert file_path.read_bytes() == file_content
