"""A script for archiving raw PUDL data on Zenodo."""

import asyncio
import logging

import click
import coloredlogs
from dotenv import load_dotenv

from pudl_archiver import ARCHIVERS, archive_dataset, archive_fsspec_metadata
from pudl_archiver.archivers.validate import RunSummary
from pudl_archiver.utils import PRODUCTION_FSSPEC_DEPOSITION_ROOT, RunSettings

logger = logging.getLogger("catalystcoop.pudl_archiver")


@click.group
def pudl_archiver():
    """Top level pudl_archiver command."""
    load_dotenv()
    logger.setLevel(logging.INFO)
    log_format = "%(asctime)s [%(levelname)8s] %(name)s:%(lineno)s %(message)s"
    coloredlogs.install(fmt=log_format, level=logging.INFO, logger=logger)


@pudl_archiver.command
def list_datasets():
    """Command to list all datasets for which there is an archiver."""
    for name in sorted(ARCHIVERS.keys()):
        print(name)


@pudl_archiver.group
def archive():
    """Group for archive commands."""


# Define a set of shared options for the archive group of commands
initialize_option = click.option(
    "--initialize",
    is_flag=True,
    help="Initialize new deposition by reserving a DOI. If used with the fsspec"
    " depositor, this will try to create the directory at the specified deposition-path.",
)
auto_publish_option = click.option(
    "--auto-publish",
    is_flag=True,
    help="Automatically publish a deposition, rather than requiring manual review before publishing.",
)
clobber_unchanged_option = click.option(
    "--clobber-unchanged",
    is_flag=True,
    help="Delete draft deposition if unchanged.",
)
refresh_metadata_option = click.option(
    "--refresh-metadata",
    is_flag=True,
    help="Regenerate metadata from PUDL data source rather than existing archived metadata.",
)
only_years_option = click.option(
    "--only-years",
    "-y",
    multiple=True,
    type=int,
    help="Years to download data for. Supported datasets: censusdp1tract, censuspep, "
    "eia176, eia191, eia757a, eia860, eia860m, eia861, eia923, eia930, "
    "eiaaeo, eiamecs, eiawater, eiasteo, epacamd_eia, epacems, epaegrid, ferc1, ferc2, "
    "ferc6, ferc60, ferc714, mshamines, nrelatb, phmsagas, usgsuswtdb",
)
dataset_argument = click.argument("dataset", type=str)
max_run_minutes_option = click.option(
    "--max-run-minutes",
    type=click.FloatRange(min=0, min_open=True),
    envvar="PUDL_ARCHIVER_MAX_RUN_MINUTES",
    help="Stop downloading after this many minutes and fail the run, while there is "
    "still time to write the run summary that a retry needs.",
)


@archive.command
@initialize_option
@auto_publish_option
@clobber_unchanged_option
@refresh_metadata_option
@only_years_option
@dataset_argument
@click.option("--sandbox", is_flag=True, help="Use Zenodo sandbox server")
def zenodo(
    sandbox: bool,
    initialize: bool,
    auto_publish: bool,
    clobber_unchanged: bool,
    refresh_metadata: bool,
    only_years: tuple[int],
    dataset: str,
):
    """Archive DATASET to zenodo."""
    asyncio.run(
        archive_dataset(
            dataset=dataset,
            run_settings=RunSettings(
                initialize=initialize,
                retry_run=None,
                refresh_metadata=refresh_metadata,
                auto_publish=auto_publish,
                clobber_unchanged=clobber_unchanged,
                summary_file=f"{dataset}_run_summary.json",
                only_years=only_years,
                depositor="zenodo",
                depositor_args={"sandbox": sandbox},
            ),
        )
    )


@archive.command
@initialize_option
@auto_publish_option
@clobber_unchanged_option
@refresh_metadata_option
@only_years_option
@max_run_minutes_option
@dataset_argument
@click.argument(
    "deposition-path",
    type=str,
)
def fsspec(
    initialize: bool,
    auto_publish: bool,
    clobber_unchanged: bool,
    refresh_metadata: bool,
    only_years: tuple[int],
    max_run_minutes: float | None,
    dataset: str,
    deposition_path: str,
):
    """Archive DATASET to DEPOSITION_PATH.

    DEPOSITION_PATH is a configurable path used by the fsspec depositor that should
    be in an fsspec compatible format like: 'file://local/path/to/folder' or
    'file:///absolute/path/to/folder' or 'gs://path/to/gcs_bucket'
    """
    asyncio.run(
        archive_dataset(
            dataset=dataset,
            run_settings=RunSettings(
                initialize=initialize,
                retry_run=None,
                refresh_metadata=refresh_metadata,
                auto_publish=auto_publish,
                clobber_unchanged=clobber_unchanged,
                summary_file=f"{dataset}_run_summary.json",
                only_years=only_years,
                depositor="fsspec",
                max_run_minutes=max_run_minutes,
                depositor_args={"deposition_path": deposition_path},
            ),
        )
    )


@archive.command
@initialize_option
@dataset_argument
@click.argument(
    "deposition-path",
    type=str,
    default=None,
)
@click.option(
    "--sandbox",
    is_flag=True,
    help="Use Zenodo sandbox server. Sandbox is always used, regardless of this "
    "flag, when DEPOSITION_PATH isn't under gs://archives.catalyst.coop.",
)
def fsspec_metadata(
    sandbox: bool,
    initialize: bool,
    dataset: str,
    deposition_path: str | None,
):
    """Archive the datapackage.json of an fsspec archive on Zenodo.

    For datasets too large for Zenodo, whose data is archived with the fsspec
    depositor. Reads the unpublished datapackage.json from the workspace of the
    archive at DEPOSITION_PATH, stamps it with the version and DOI of a new Zenodo
    draft, uploads it there, and saves the stamped copy back to the workspace. The
    Zenodo draft is never published automatically, and must be reviewed and
    published manually.

    DEPOSITION_PATH defaults to DATASET under gs://archives.catalyst.coop, the only
    legitimate production destination for fsspec data archives. If it's overridden
    to a path that isn't under that root, the metadata is always archived to Zenodo
    sandbox instead of production.
    """
    if deposition_path is None:
        deposition_path = f"{PRODUCTION_FSSPEC_DEPOSITION_ROOT}/{dataset}"
    asyncio.run(
        archive_fsspec_metadata(
            dataset=dataset,
            source_path=deposition_path,
            run_settings=RunSettings(
                initialize=initialize,
                summary_file=f"{dataset}_metadata_summary.json",
                depositor="zenodo",
                depositor_args={"sandbox": sandbox},
            ),
        )
    )


@pudl_archiver.command
@click.argument(
    "summary-file",
    type=str,
)
def publish_run(summary_file: str):
    """Publish the results from a successful run that did not have ``auto-publish`` set.

    Args:
         summary_file: A string pointing to a Run Summary JSON file output by a previous run which
    which completed succesfully, but didn't publish its results. All run settings will
    be inherited from the previous run except for ``auto-publish``, which will be
    set to ``True``.
    """
    # Load run summary from successful run
    previous_run_summary = RunSummary.load_previous_run(
        summary_file=summary_file, auto_publish=True
    )

    # Find which partitions failed/succeeded in previous run
    failed_partitions = previous_run_summary.failed_partitions
    successful_partitions = previous_run_summary.successful_partitions

    if (failed_partitions != {}) or (not previous_run_summary.success):
        raise RuntimeError(
            "publish-run should not be called on a run with failed partitions."
            "Instead, use the retry-run command."
            f"Found the following failed partitions: {failed_partitions.keys()}"
        )

    # Run the archiver with settings from previous run
    # Given that failed_partitions is empty, this will only attempt to
    # publish the outputs of the previous run Publication is still subject to archive validation rules
    asyncio.run(
        archive_dataset(
            dataset=previous_run_summary.dataset_name,
            run_settings=previous_run_summary.run_settings,
            skip_partitions=successful_partitions,
            skip_checksums=previous_run_summary.uploaded_checksums,
        )
    )


@pudl_archiver.command
@auto_publish_option
@max_run_minutes_option
@click.argument(
    "summary-file",
    type=str,
)
def retry_run(summary_file: str, auto_publish: bool, max_run_minutes: float | None):
    """Retry a previous run of the archiver by passing a JSON summary file from the run.

    SUMMARY_FILE Points to a Run Summary JSON file output by a previous run which
    failed. All run settings will be inherited from the previous run except for ``auto-publish``,
    which will be overridden by this CLI to avoid accidental publication on a retry.
    ``auto-publish`` defaults to False in all cases. ``max-run-minutes`` is also
    overridden, if it's given.
    """
    # Load run summary from failed run
    failed_run_summary = RunSummary.load_previous_run(
        summary_file=summary_file, auto_publish=auto_publish
    )

    # Find which partitions failed/succeeded in previous run
    successful_partitions = failed_run_summary.successful_partitions

    if failed_run_summary.success:
        raise RuntimeError(
            "retry-run should not be called on a run with no failed partitions"
            " or validation errors. Instead, use the publish-run command."
        )

    if max_run_minutes is not None:
        failed_run_summary.run_settings.max_run_minutes = max_run_minutes

    # Run the archiver with settings from previous run
    # Given that failed partitions is not empty this will retry these partitions
    asyncio.run(
        archive_dataset(
            dataset=failed_run_summary.dataset_name,
            run_settings=failed_run_summary.run_settings,
            skip_partitions=successful_partitions,
            skip_checksums=failed_run_summary.uploaded_checksums,
        )
    )


def main():
    """Kick off async script."""
    pudl_archiver()
