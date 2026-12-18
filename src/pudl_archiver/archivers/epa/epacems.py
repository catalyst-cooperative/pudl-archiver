"""Download EPACEMS data."""

from collections.abc import Iterable
from itertools import groupby

from pudl_archiver.archivers.classes import (
    ArchiveAwaitable,
)
from pudl_archiver.archivers.epa.epacampdapi import (
    BulkFile,
    EpaCampdArchiver,
)


class EpaCemsArchiver(EpaCampdArchiver):
    """Archiver for EPA CAMPD bulk emissions data."""

    name = "epacems"
    concurrency_limit = 2
    allowed_file_rel_diff = 0.35
    bulk_file_type = BulkFile

    def _filter_bulk_files(self, bulk_files: Iterable[BulkFile]) -> Iterable[BulkFile]:
        return [
            file
            for file in bulk_files
            if file.metadata.data_type == "Emissions"
            and file.metadata.data_sub_type == "Hourly"
            and file.metadata.quarter in {1, 2, 3, 4}
            and self.valid_year(file.metadata.year)
        ]

    async def get_resources(self) -> ArchiveAwaitable:
        """Coordinate archiving of EPA CEMS data."""
        bulk_files = await self._get_bulk_files()
        quarterly_emissions_files = self._filter_bulk_files(bulk_files)

        self.logger.info(f"Downloading {len(quarterly_emissions_files)} total files.")
        self.logger.debug(f"File info: {quarterly_emissions_files}")

        files_by_year = groupby(
            sorted(
                quarterly_emissions_files,
                key=lambda bulk_file: bulk_file.metadata.year,
            ),
            lambda bulk_file: bulk_file.metadata.year,
        )
        for year, files in files_by_year:
            yield self.get_year_quarter_resource(year, list(files))
