"""Tool to download data resources and create archives on Zenodo for use in PUDL."""

import asyncio
import json
import logging
from pathlib import Path

import aiohttp

from pudl_archiver.archivers.classes import AbstractDatasetArchiver
from pudl_archiver.frictionless import Partitions
from pudl_archiver.orchestrator import orchestrate_metadata_archive, orchestrate_run
from pudl_archiver.utils import (
    PRODUCTION_FSSPEC_DEPOSITION_ROOTS,
    USER_AGENT,
    RunSettings,
    is_production_deposition_path,
)

logger = logging.getLogger(f"catalystcoop.{__name__}")


def all_archivers():
    """List all Archivers that have been defined."""
    dirpath = Path(__file__).parent
    pyfiles = [
        path.relative_to(dirpath)
        for path in dirpath.glob("archivers/**/*.py")
        if path.stem != "__init__"
    ]
    module_names = [f"pudl_archiver.{str(p).replace('/', '.')[:-3]}" for p in pyfiles]
    for module in module_names:
        # AbstractDatasetArchiver won't know about the subclasses unless they are imported
        __import__(module)

    def all_subclasses(cls):
        """If a subclass has subclasses, include them in the list. Remove intermediaries."""
        subclasses = set()
        queue = set(cls.__subclasses__())
        rejected = set()
        while queue:
            c = queue.pop()
            if c in rejected:
                continue
            subsubclasses = set(c.__subclasses__())
            if subsubclasses:
                rejected.add(c)
                queue = queue.union(subsubclasses)
            else:
                subclasses.add(c)
        return subclasses

    return all_subclasses(AbstractDatasetArchiver)


ARCHIVERS = {archiver.name: archiver for archiver in all_archivers()}


def _make_session() -> aiohttp.ClientSession:
    """Create the HTTP session shared by archive runs."""

    async def on_request_start(session, trace_config_ctx, params):
        logger.debug(f"Starting request {params.url}: headers {params.headers}")

    async def on_response_chunk_received(session, trace_config_ctx, params):
        logger.debug(f"Chunk received from {params.url}")

    async def on_request_end(session, trace_config_ctx, params):
        logger.debug(f"Ending request {params.url}: response {params.response.status}")
        logger.debug(f"Sent headers: {params.response.request_info.headers}")

    trace_config = aiohttp.TraceConfig()
    trace_config.on_request_start.append(on_request_start)
    trace_config.on_response_chunk_received.append(on_response_chunk_received)
    trace_config.on_request_end.append(on_request_end)

    connector = aiohttp.TCPConnector(limit_per_host=20, force_close=True)
    return aiohttp.ClientSession(
        trace_configs=[trace_config],
        connector=connector,
        raise_for_status=False,
        timeout=aiohttp.ClientTimeout(total=10 * 60),
        headers={"User-Agent": USER_AGENT},
    )


async def archive_dataset(
    dataset: str,
    run_settings: RunSettings,
    skip_partitions: dict[str, Partitions] | None = None,
    skip_checksums: dict[str, str] | None = None,
):
    """A CLI for the PUDL Zenodo Storage system.

    Args:
        dataset: Name of the dataset.
        run_settings: Settings of the run.
        skip_partitions: Partitions that a previous run archived, which a retry
            doesn't need to download again.
        skip_checksums: Checksums that the files of ``skip_partitions`` had in the
            draft at the end of the previous run, so a retry can check they still do.
    """
    # Archivers may change the working directory during the run, so resolve the
    # summary file path now, before any archiver can change the working directory.
    summary_path = (
        Path(run_settings.summary_file).absolute()
        if run_settings.summary_file is not None
        else None
    )

    async with _make_session() as session:
        # List to gather all archivers to run asyncronously
        cls = ARCHIVERS.get(dataset)
        if not cls:
            raise RuntimeError(f"Dataset {dataset} not supported")
        summary, _published = await orchestrate_run(
            dataset=dataset,
            archiver_factory=lambda prior_state: cls(
                session,
                run_settings.only_years,
                prior_state=prior_state,
            ),
            run_settings=run_settings,
            session=session,
            skip_partitions=skip_partitions,
            skip_checksums=skip_checksums,
        )

    if summary_path is not None:
        await asyncio.to_thread(
            summary_path.write_text,
            json.dumps(summary.model_dump(), indent=2),
        )

    # Check validation results of all runs that aren't unchanged
    if not summary.success:
        failed = summary.get_failed_tests()
        lines = [f"Archive validation failed: {len(failed)} test(s) did not pass.\n"]
        for test in failed:
            required = "required" if test.required_for_run_success else "optional"
            lines.append(f"  FAILED [{required}] {test.name}")
            lines.append(f"    {test.description}")
            if test.notes:
                lines.append(f"    Notes: {'; '.join(test.notes)}")
            lines.append("")
        raise RuntimeError("\n".join(lines))


async def archive_fsspec_metadata(
    dataset: str,
    source_path: str,
    run_settings: RunSettings,
):
    """Archive the datapackage.json of an fsspec archive as a Zenodo draft.

    Meant for datasets too large for Zenodo, whose data is archived with the fsspec
    depositor. See :func:`pudl_archiver.orchestrator.orchestrate_metadata_archive`.

    ``gs://archives.catalyst.coop`` is the only legitimate production destination
    for fsspec data archives. If ``source_path`` isn't under that root, the metadata
    is archived to Zenodo sandbox instead of production, regardless of the
    ``sandbox`` depositor arg, so that a test or scratch deposition can never
    accidentally publish a draft to production Zenodo.
    """
    requested_sandbox = run_settings.depositor_args.get("sandbox", False)
    sandbox = requested_sandbox or not is_production_deposition_path(source_path)
    if sandbox and not requested_sandbox:
        logger.warning(
            f"{source_path} is not the production deposition path "
            f"(one of {PRODUCTION_FSSPEC_DEPOSITION_ROOTS}), so archiving metadata to Zenodo "
            "sandbox instead of production."
        )
    run_settings = run_settings.model_copy(
        update={"depositor_args": run_settings.depositor_args | {"sandbox": sandbox}}
    )

    async with _make_session() as session:
        summary = await orchestrate_metadata_archive(
            dataset=dataset,
            source_path=source_path,
            run_settings=run_settings,
            session=session,
        )

    if run_settings.summary_file is not None and summary is not None:
        await asyncio.to_thread(
            Path(run_settings.summary_file).write_text,
            json.dumps(summary.model_dump(), indent=2),
        )
