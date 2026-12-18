"""Pytest configuration module."""

import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest


@pytest.fixture()
def datapackage():
    """Create test datapackage descriptor."""
    # Imported here because importing pudl_archiver.frictionless loads the PUDL
    # datapackage descriptor, which has to wait until tests/unit/conftest.py has
    # pointed PUDL_DATAPACKAGE_PATH at the checked-in fixture.
    from pudl_archiver.frictionless import DataPackage

    return DataPackage(
        name="pudl_test",
        title="PUDL Test",
        description="Test dataset for the sandbox, thanks!",
        keywords=[],
        contributors=[],
        sources=[],
        licenses=[],
        resources=[],
        created=str(datetime.now(tz=UTC)),
        version="1.0.0",
    )


@pytest.fixture()
def bad_zipfile(tmp_path):
    """Create a fake bad zipfile as a temp file."""
    base_path = tmp_path / "bad"
    base_path.mkdir()
    zip_path = base_path / "bad.zip"
    with Path.open(zip_path, "wb") as archive:
        archive.write(b"Fake non-zipfile data")

    yield zip_path


@pytest.fixture()
def fixed_bad_zipfile(tmp_path):
    """Create a fixed version of 'bad.zip' as a temp file."""
    base_path = tmp_path / "fixed_bad"
    base_path.mkdir()
    zip_path = base_path / "bad.zip"
    with (
        zipfile.ZipFile(zip_path, "w") as archive,
        archive.open("test.txt", "w") as file,
    ):
        file.write(b"Test fixed bad zipfile")

    yield zip_path


@pytest.fixture()
def good_zipfile(tmp_path):
    """Create a fake good zipfile in temporary directory."""
    zip_path = tmp_path / "good.zip"
    with (
        zipfile.ZipFile(zip_path, "w") as archive,
        archive.open("test.txt", "w") as file,
    ):
        file.write(b"Test good zipfile")

    yield zip_path
