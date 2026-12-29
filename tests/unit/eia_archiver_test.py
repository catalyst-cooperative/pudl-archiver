import zipfile

import pytest

from pudl_archiver.archivers.eia.eia860 import Eia860Archiver
from pudl_archiver.archivers.eia.eia860m import Eia860MArchiver
from pudl_archiver.archivers.eia.eia861 import Eia861Archiver
from pudl_archiver.archivers.eia.eia923 import Eia923Archiver


@pytest.mark.asyncio
async def test_eia860(mocker):
    mock_session = mocker.AsyncMock()
    urls = [
        f"https://www.eia.gov/electricity/data/eia860/xls/eia860{y}.zip"
        for y in range(2000, 2023)
    ]
    get_hyperlinks = mocker.AsyncMock(return_value=urls)
    mocker.patch(
        "pudl_archiver.archivers.eia.eia860.Eia860Archiver.get_hyperlinks",
        get_hyperlinks,
    )
    archiver = Eia860Archiver(mock_session, only_years=[2019, 2022])
    resources = [res async for res in archiver.get_resources()]
    assert len(resources) == 2
    # Close without awaiting: download_zipfile isn't mocked here, so actually
    # running these would attempt real downloads.
    for resource in resources:
        resource.close()


@pytest.mark.asyncio
async def test_eia860m(mocker, tmp_path):
    mock_session = mocker.AsyncMock()
    urls = [
        f"https://www.eia.gov/electricity/data/eia860m/xls/{m}_generator{y}.xlsx"
        for y in range(2000, 2023)
        for m in [
            "january",
            "february",
            "march",
            "april",
            "may",
            "june",
            "july",
            "august",
            "september",
            "october",
            "november",
            "december",
        ]
    ]
    get_hyperlinks = mocker.AsyncMock(return_value=urls)
    mocker.patch(
        "pudl_archiver.archivers.eia.eia860m.Eia860MArchiver.get_hyperlinks",
        get_hyperlinks,
    )

    def make_fake_file(_url, file, **_kwargs):
        with (tmp_path / file).open("w") as f:
            f.write(f"fake data for {file}")

    mocker.patch(
        "pudl_archiver.archivers.eia.eia860m.Eia860MArchiver.download_file",
        mocker.AsyncMock(side_effect=make_fake_file),
    )
    archiver = Eia860MArchiver(mock_session, only_years=[2019, 2022])
    resources = [res async for res in archiver.get_resources()]
    assert len(resources) == 2
    for resource in resources:
        info = await resource
        assert len(info.partitions["year_month"]) == 12


@pytest.mark.asyncio
async def test_eia861(mocker):
    mock_session = mocker.AsyncMock()
    urls = [
        f"https://www.eia.gov/electricity/data/eia861/zip/f861{y}.zip"
        for y in [95, 96, 11, 12, 2019, 2022]
    ]
    get_hyperlinks = mocker.AsyncMock(return_value=urls)
    mocker.patch(
        "pudl_archiver.archivers.eia.eia861.Eia861Archiver.get_hyperlinks",
        get_hyperlinks,
    )
    archiver = Eia861Archiver(mock_session, only_years=[2019, 2022])
    resources = [res async for res in archiver.get_resources()]
    assert len(resources) == 2
    # Close without awaiting: download_zipfile isn't mocked here, so actually
    # running these would attempt real downloads.
    for resource in resources:
        resource.close()


@pytest.mark.asyncio
async def test_eia923(mocker):
    mock_session = mocker.AsyncMock()
    urls = [
        f"https://www.eia.gov/electricity/data/eia923/zip/f923_{y}.zip"
        for y in range(2002, 2023)
    ]
    get_hyperlinks = mocker.AsyncMock(return_value=urls)
    mocker.patch(
        "pudl_archiver.archivers.eia.eia923.Eia923Archiver.get_hyperlinks",
        get_hyperlinks,
    )
    archiver = Eia923Archiver(mock_session, only_years=[2019, 2022])
    resources = [res async for res in archiver.get_resources()]
    assert len(resources) == 2
    # Close without awaiting: download_zipfile isn't mocked here, so actually
    # running these would attempt real downloads.
    for resource in resources:
        resource.close()


# The links as they appear on EIA's pages, which mix relative and absolute paths.
EIA923_LINKS = [
    "xls/f923_2025.zip",
    "archive/xls/f923_2008.zip",
    "archive/xls/f906920_2001.zip",
    "archive/xls/f906nonutil2000.zip",
    "archive/xls/f906nonutil1999.zip",
    "archive/xls/f906nonutil1989.zip",
    "xls/eia906dbnotes.xls",
    "eia906u.php",
]
EIA906U_LINKS = [
    "F759layout_um.txt",
    "F759layout_u.txt",
    "/electricity/data/eia923/archive/xls/utility/f7592000mu.xls",
    "/electricity/data/eia923/archive/xls/utility/f7592000u.xls",
    "/electricity/data/eia923/archive/xls/utility/f7591995u.xls",
    "/electricity/data/eia923/archive/xls/utility/f7591970u.xls",
]
EIA923_URL = "https://www.eia.gov/electricity/data/eia923"
NONUTILITY_1989_1998 = {
    "year": list(range(1989, 1999)),
    "respondents": "non-utility",
}


@pytest.fixture
def eia923_downloads(mocker):
    """Serve the links on EIA's two pages, and record which URLs are downloaded."""
    downloaded = []

    async def fake_get_hyperlinks(_self, url, pattern):
        links = EIA906U_LINKS if url.endswith("eia906u.php") else EIA923_LINKS
        return {link: "XLS" for link in links if pattern.search(link)}

    async def fake_download_zipfile(_self, url, zip_path):
        downloaded.append(url)
        with zipfile.ZipFile(zip_path, "w") as archive:
            archive.writestr("data.txt", url)

    async def fake_download_file(_self, url, file_path, **_kwargs):
        downloaded.append(url)
        file_path.write_bytes(bytes.fromhex("d0cf11e0a1b11ae1"))

    archiver = "pudl_archiver.archivers.eia.eia923.Eia923Archiver"
    mocker.patch(f"{archiver}.get_hyperlinks", fake_get_hyperlinks)
    mocker.patch(f"{archiver}.download_zipfile", fake_download_zipfile)
    mocker.patch(f"{archiver}.download_file", fake_download_file)
    return downloaded


@pytest.mark.asyncio
async def test_eia923_filenames_and_partitions(mocker, eia923_downloads):
    archiver = Eia923Archiver(mocker.AsyncMock())
    resources = {
        name: info.partitions async for name, info in archiver.download_all_resources()
    }

    assert resources == {
        "eia923-2025.zip": {"year": 2025, "respondents": "all"},
        "eia923-2008.zip": {"year": 2008, "respondents": "all"},
        "eia923-2001.zip": {"year": 2001, "respondents": "all"},
        "eia923-nonutility-2000.zip": {"year": 2000, "respondents": "non-utility"},
        "eia923-nonutility-1999.zip": {"year": 1999, "respondents": "non-utility"},
        "eia923-nonutility-1989-1998.zip": NONUTILITY_1989_1998,
        "eia923-utility-2000.zip": {"year": 2000, "respondents": "utility"},
        "eia923-utility-1995.zip": {"year": 1995, "respondents": "utility"},
        "eia923-utility-1970.zip": {"year": 1970, "respondents": "utility"},
    }
    assert all(validation.success for validation in archiver.file_validations)
    assert sorted(eia923_downloads) == sorted(
        [
            f"{EIA923_URL}/xls/f923_2025.zip",
            f"{EIA923_URL}/archive/xls/f923_2008.zip",
            f"{EIA923_URL}/archive/xls/f906920_2001.zip",
            f"{EIA923_URL}/archive/xls/f906nonutil2000.zip",
            f"{EIA923_URL}/archive/xls/f906nonutil1999.zip",
            f"{EIA923_URL}/archive/xls/f906nonutil1989.zip",
            f"{EIA923_URL}/archive/xls/utility/f7592000mu.xls",
            f"{EIA923_URL}/archive/xls/utility/f7592000u.xls",
            f"{EIA923_URL}/archive/xls/utility/f7591995u.xls",
            f"{EIA923_URL}/archive/xls/utility/f7591970u.xls",
        ]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "year,expected_files",
    [
        (2000, {"f7592000mu.xls", "f7592000u.xls"}),
        (1970, {"f7591970u.xls"}),
    ],
)
async def test_eia923_utility_zip_contents(
    mocker, eia923_downloads, year, expected_files
):
    archiver = Eia923Archiver(mocker.AsyncMock(), only_years=[year])
    resources = dict([res async for res in archiver.download_all_resources()])

    with zipfile.ZipFile(resources[f"eia923-utility-{year}.zip"].local_path) as archive:
        assert set(archive.namelist()) == expected_files


@pytest.mark.asyncio
async def test_eia923_only_years_in_multi_year_file(mocker, eia923_downloads):
    """A year in the middle of the 1989-1998 file should still get that file."""
    archiver = Eia923Archiver(mocker.AsyncMock(), only_years=[1995])
    resources = {
        name: info.partitions async for name, info in archiver.download_all_resources()
    }

    assert resources == {
        "eia923-nonutility-1989-1998.zip": NONUTILITY_1989_1998,
        "eia923-utility-1995.zip": {"year": 1995, "respondents": "utility"},
    }
