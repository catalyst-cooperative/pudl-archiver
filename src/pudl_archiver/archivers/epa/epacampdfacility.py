"""Download EPAMATS data."""

import os
from collections.abc import Iterable
from typing import ClassVar

from pydantic import ValidationError

from pudl_archiver.archivers.classes import (
    AbstractDatasetArchiver,
    ArchiveAwaitable,
    ResourceInfo,
)
from pudl_archiver.archivers.epa.epacems import BulkFile
from pudl_archiver.frictionless import ZipLayout


class CampdFacilityMetadata(BulkFile.Metadata):
    """Unlike the other two data sources, we expect these fields to be blank."""

    quarter: str | None = None
    data_sub_type: str | None = None


class CampdFacilityBulkFile(BulkFile):
    """Bulk file format for EPA facility data (without quarter or sub-type fields)."""

    metadata: CampdFacilityMetadata


class EpaCampdFacilityArchiver(AbstractDatasetArchiver):
    """EPA CAMPD Facility/Unit data archiver."""

    name = "epacampdfacility"

    base_url = "https://api.epa.gov/easey/bulk-files/"
    # Set API key to CEMS key - CEMS and MATS come from the same API
    parameters: ClassVar[dict[str, str | None]] = {
        "api_key": os.environ.get("EPACEMS_API_KEY")
    }

    def __filter_for_complete_metadata(
        self, files_responses: list[dict]
    ) -> Iterable[CampdFacilityBulkFile]:
        """Silently drop files that don't have year/data-subtype/etc."""
        for f in files_responses:
            try:
                yield CampdFacilityBulkFile(**f)
            except ValidationError:
                continue

    async def get_resources(self) -> ArchiveAwaitable:
        """Download EPA MATS resources."""
        response = await self.get_json(
            "https://api.epa.gov/easey/camd-services/bulk-files",
            params=self.parameters,
        )
        if "items" not in response:
            raise AssertionError(f"EPA CAMD API request did not succeed: {response}")
        bulk_files = self.__filter_for_complete_metadata(response["items"])
        annual_facility_data = [
            file
            for file in bulk_files
            if "Facility" in file.metadata.data_type
            and self.valid_year(file.metadata.year)
        ]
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
