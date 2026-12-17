"""Shared archiving methods used by all EPA CAMPD API datasets.

Data downloaded through the EPA's EASEY archive portal, which serves the CAMPD data,
is downloaded using a class that defines shared methods, and is sub-classed to
handle data-set specific calls (e.g., filtering the data).
"""

import datetime
import os
from collections.abc import Iterable
from typing import ClassVar

from pydantic import BaseModel, ConfigDict, ValidationError
from pydantic.alias_generators import to_camel

from pudl_archiver.archivers.classes import (
    AbstractDatasetArchiver,
    ResourceInfo,
)
from pudl_archiver.frictionless import ZipLayout


class BulkFile(BaseModel):
    """The shape of the object returned by calls to the EASEY bulk API endpoint."""

    class Metadata(BaseModel):
        """File-specific metadata returned by the bulk API endpoint."""

        year: int
        quarter: int
        data_type: str
        data_sub_type: str

        model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)

    filename: str
    s3_path: str
    bytes: int
    mega_bytes: float
    giga_bytes: float
    last_updated: datetime.datetime
    metadata: Metadata

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class EpaCampdArchiver(AbstractDatasetArchiver):
    """Shared implementation for EPA CAMPD bulk-file archives."""

    base_url = "https://api.epa.gov/easey/bulk-files/"
    parameters: ClassVar[dict[str, str | None]] = {
        "api_key": os.environ.get("EPACEMS_API_KEY")
    }

    bulk_file_type: type[BulkFile] = BulkFile

    def _filter_for_complete_metadata(
        self, files_responses: list[dict]
    ) -> Iterable[BulkFile]:
        """Silently discard API items that do not match this archive's model.

        Each archiver has a slightly different model of what the responses should
        look like and is expected to silently skip records that don't meet this
        format (e.g. for the emissions data, the per-state-year aggregate files,
        which have no "quarter" field).
        """
        for response in files_responses:
            try:
                yield self.bulk_file_type(**response)
            except ValidationError:
                continue

    async def _get_bulk_files(self) -> Iterable[BulkFile]:
        if self.parameters.get("api_key") is None:
            raise ValueError(
                "Need to set an API key as an env var called EPACEMS_API_KEY."
            )
        response = await self.get_json(
            "https://api.epa.gov/easey/camd-services/bulk-files",
            params=self.parameters,
        )
        if "items" not in response:
            raise AssertionError(f"EPA CAMD API request did not succeed: {response}")

        return self._filter_for_complete_metadata(response["items"])

    def _filter_bulk_files(self, bulk_files: Iterable[BulkFile]) -> Iterable[BulkFile]:
        """Archive-specific bulk-file selection hook."""
        raise NotImplementedError

    async def get_year_quarter_resource(
        self, year: int, files: Iterable[BulkFile]
    ) -> ResourceInfo:
        """For files with year-quarter data, download quarterly files to yearly zip."""
        zip_path = self.download_directory / f"{self.name}-{year}.zip"
        data_paths_in_archive = set()

        for file in files:
            url = self.base_url + file.s3_path
            quarter = file.metadata.quarter
            self.logger.info(
                f"Downloading {year} Q{quarter} {self.name} data from {url}."
            )

            filename = f"{self.name}-{year}q{quarter}.csv"
            file_path = self.download_directory / filename
            await self.download_file(url=url, file_path=file_path)
            self.add_to_archive(
                zip_path=zip_path,
                filename=filename,
                blob=file_path.open("rb"),
            )
            data_paths_in_archive.add(filename)
            file_path.unlink()

        return ResourceInfo(
            local_path=zip_path,
            partitions={
                "year_quarter": sorted(
                    [f"{year}q{file.metadata.quarter}" for file in files]
                )
            },
            layout=ZipLayout(file_paths=data_paths_in_archive),
        )
