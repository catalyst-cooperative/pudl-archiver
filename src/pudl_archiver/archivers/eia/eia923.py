"""Download EIA-923 data, including the predecessor forms used before 2001."""

import re
from collections import defaultdict
from pathlib import Path
from urllib.parse import urljoin

from pudl_archiver.archivers.classes import (
    AbstractDatasetArchiver,
    ArchiveAwaitable,
    ResourceInfo,
)
from pudl_archiver.frictionless import ZipLayout

BASE_URL = "https://www.eia.gov/electricity/data/eia923/"
UTILITY_URL = urljoin(BASE_URL, "eia906u.php")

# EIA publishes the earliest non-utility data as one file covering several years, but
# only the first of them is in the link.
MULTI_YEAR_NONUTILITY_FILES = {1989: list(range(1989, 1999))}


class Eia923Archiver(AbstractDatasetArchiver):
    """EIA 923 archiver."""

    name = "eia923"

    async def get_resources(self) -> ArchiveAwaitable:
        """Download EIA-923 resources.

        From 2001 on there is one file per year for all respondents. Before that, data
        from utilities and non-utilities were published separately.
        """
        link_pattern = re.compile(r"f(923_|906920_|906nonutil)(\d{4})(er)*\.zip")
        for link in await self.get_hyperlinks(BASE_URL, link_pattern):
            match = link_pattern.search(link)
            if not match:
                continue
            year = int(match.group(2))
            if match.group(1) == "906nonutil":
                years = MULTI_YEAR_NONUTILITY_FILES.get(year, [year])
                if any(self.valid_year(y) for y in years):
                    yield self.get_nonutility_resource(link, years)
            elif self.valid_year(year):
                yield self.get_year_resource(link, year)

        # Some years have both a monthly (f7592000mu.xls) and an annual (f7592000u.xls)
        # file, which belong in the same zipfile.
        utility_pattern = re.compile(r"f759(\d{4})m?u\.xls")
        utility_links = defaultdict(list)
        for link in await self.get_hyperlinks(UTILITY_URL, utility_pattern):
            match = utility_pattern.search(link)
            if match and self.valid_year(match.group(1)):
                utility_links[int(match.group(1))].append(link)
        for year, links in utility_links.items():
            yield self.get_utility_resource(links, year)

    async def get_year_resource(self, link: str, year: int) -> ResourceInfo:
        """Download zip file with data from all respondents."""
        download_path = self.download_directory / f"eia923-{year}.zip"
        await self.download_zipfile(urljoin(BASE_URL, link), download_path)

        return ResourceInfo(
            local_path=download_path, partitions={"year": year, "respondents": "all"}
        )

    async def get_nonutility_resource(
        self, link: str, years: list[int]
    ) -> ResourceInfo:
        """Download zip file with pre-2001 data from non-utilities."""
        if len(years) == 1:
            year_label, year_partition = f"{years[0]}", years[0]
        else:
            year_label, year_partition = f"{years[0]}-{years[-1]}", years
        download_path = self.download_directory / f"eia923-nonutility-{year_label}.zip"
        await self.download_zipfile(urljoin(BASE_URL, link), download_path)

        return ResourceInfo(
            local_path=download_path,
            partitions={"year": year_partition, "respondents": "non-utility"},
        )

    async def get_utility_resource(self, links: list[str], year: int) -> ResourceInfo:
        """Download all of a year's pre-2001 data from utilities into one zip file."""
        download_path = self.download_directory / f"eia923-utility-{year}.zip"
        # Sort so that the zipfile doesn't depend on the order of links on the page.
        urls = {Path(link).name: urljoin(UTILITY_URL, link) for link in sorted(links)}
        for filename, url in urls.items():
            await self.download_add_to_archive_and_unlink(url, filename, download_path)

        return ResourceInfo(
            local_path=download_path,
            partitions={"year": year, "respondents": "utility"},
            layout=ZipLayout(file_paths={Path(filename) for filename in urls}),
        )
