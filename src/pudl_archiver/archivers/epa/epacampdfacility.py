"""Download EPA CAMPD facility data."""

from collections.abc import Iterable

from pudl_archiver.archivers.classes import (
    ArchiveAwaitable,
    ResourceInfo,
)
from pudl_archiver.archivers.epa.epacampdapi import (
    BulkFile,
    EpaCampdArchiver,
)
from pudl_archiver.frictionless import ZipLayout


class CampdFacilityMetadata(BulkFile.Metadata):
    """Metadata for bulk facility data files.

    Unlike the bulk file metadata for CEMS and MATS, facility
    metadata is not expected to have quarter or subtype fields.
    """

    quarter: str | None = None
    data_sub_type: str | None = None


class CampdFacilityBulkFile(BulkFile):
    """Bulk file format for EPA facility data (without quarter or sub-type fields)."""

    metadata: CampdFacilityMetadata


class EpaCampdFacilityArchiver(EpaCampdArchiver):
    """Archiver for EPA CAMPD bulk facility data."""

    name = "epacampdfacility"
    bulk_file_type = CampdFacilityBulkFile

    def _filter_bulk_files(
        self, bulk_files: Iterable[CampdFacilityBulkFile]
    ) -> Iterable[CampdFacilityBulkFile]:
        return [
            file
            for file in bulk_files
            if "Facility" in file.metadata.data_type
            and self.valid_year(file.metadata.year)
        ]

    async def get_resources(self) -> ArchiveAwaitable:
        """Download EPA MATS resources."""
        bulk_files = await self._get_bulk_files()
        annual_facility_data = self._filter_bulk_files(bulk_files)
        self.logger.info(f"Downloading {len(annual_facility_data)} total files.")
        self.logger.debug(f"File info: {annual_facility_data}")

        # We only expect one file per year, but let's check this
        # to avoid duplicating partitions.
        data_years = [file.metadata.year for file in annual_facility_data]
        assert len(data_years) == len(set(data_years)), (
            f"Found more than one file per annual partition for facility data: {annual_facility_data}"
        )

        for file in annual_facility_data:
            yield self.get_year_resource(file)

    async def get_year_resource(self, file: CampdFacilityBulkFile) -> ResourceInfo:
        """Download all available data for a year.

        Args:
            file: The file of data associated with a year.
        """
        zip_path = (
            self.download_directory / f"epacampdfacility-{file.metadata.year}.zip"
        )
        data_paths_in_archive = set()
        url = self.base_url + file.s3_path

        # Useful to debug at download time-outs.
        self.logger.info(
            f"Downloading {file.metadata.year} EPA facility data from {url}."
        )

        filename = f"epacampdfacility-{file.metadata.year}.csv"
        file_path = self.download_directory / filename
        await self.download_file(url=url, file_path=file_path)
        self.add_to_archive(
            zip_path=zip_path,
            filename=filename,
            blob=file_path.open("rb"),
        )
        data_paths_in_archive.add(filename)
        # Don't want to leave multiple giant CSVs on disk, so delete
        # immediately after they're safely stored in the ZIP
        file_path.unlink()

        return ResourceInfo(
            local_path=zip_path,
            partitions={
                "year": file.metadata.year,
            },
            layout=ZipLayout(file_paths=data_paths_in_archive),
        )
