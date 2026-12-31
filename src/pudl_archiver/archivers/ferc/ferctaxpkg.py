"""Archive the FERC XBRL taxonomy packages.

FERC lists these packages on a page that is all JavaScript and blocks automated access:
https://ecollection.ferc.gov/taxonomyHistory. Until we can get them from there, we
download them by hand and store them in the private sources.catalyst.coop bucket.

To add new packages, which FERC usually publishes once a year:

1. Upload the packages to ``gs://sources.catalyst.coop/ferctaxpkg/`` without renaming
   them.
2. Add a row for each one to ``ferctaxpkg-manifest.csv`` in the same place, and fill in
   the ``last_quarter`` of the versions they replace.
3. Update the download date in ``README.md``, and anything else that has changed.
4. Run this archiver.
"""

import csv
import io

from google.cloud import storage

from pudl_archiver.archivers.classes import (
    AbstractDatasetArchiver,
    ArchiveAwaitable,
    ResourceInfo,
)
from pudl_archiver.frictionless import Partitions

MANIFEST = "ferctaxpkg-manifest.csv"
DOCUMENTATION = {MANIFEST, "README.md"}


class FercTaxPkgArchiver(AbstractDatasetArchiver):
    """FERC XBRL taxonomy package archiver."""

    name = "ferctaxpkg"
    bucket_name = "sources.catalyst.coop"
    # A year's new packages add 17-20% to the size of the archive.
    allowed_dataset_rel_diff = 0.25

    async def get_resources(self) -> ArchiveAwaitable:
        """Download the packages listed in the manifest, and the documentation."""
        bucket = storage.Client().get_bucket(self.bucket_name)
        prefix = f"{self.name}/"
        blobs = {
            blob.name.removeprefix(prefix): blob
            for blob in bucket.list_blobs(prefix=prefix)
            if not blob.name.endswith("/")
        }
        manifest = list(csv.DictReader(io.StringIO(blobs[MANIFEST].download_as_text())))

        expected = {row["original_filename"] for row in manifest} | DOCUMENTATION
        if expected != set(blobs):
            raise AssertionError(
                f"The files in gs://{self.bucket_name}/{prefix} don't match {MANIFEST}. "
                f"Missing: {sorted(expected - set(blobs))}. "
                f"Not in the manifest: {sorted(set(blobs) - expected)}."
            )

        for row in manifest:
            partitions = {"form": row["form"], "version": row["version"]}
            filename = f"{self.name}-{row['form']}-{row['version']}.zip"
            if row["filename"] != filename:
                raise AssertionError(
                    f"{MANIFEST} has {row['filename']} where {filename} was expected."
                )
            blob = blobs[row["original_filename"]]
            yield self.get_gcs_resource(blob, filename, partitions), partitions

        # These have no partitions, so the datastore can't select them by partition.
        for filename in sorted(DOCUMENTATION):
            # PUDL's datastore only accepts lowercase resource names.
            yield self.get_gcs_resource(blobs[filename], filename.lower(), {}), {}

    async def get_gcs_resource(
        self, blob: storage.Blob, filename: str, partitions: Partitions
    ) -> ResourceInfo:
        """Download a file from GCS, and give it the name it has in the archive."""
        download_path = self.download_directory / filename
        self.logger.info(f"Downloading {blob.name} to {download_path}")
        blob.download_to_filename(download_path)
        return ResourceInfo(local_path=download_path, partitions=partitions)
