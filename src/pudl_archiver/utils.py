"""Utility functions used in multiple places within PUDL archiver."""

import asyncio
import logging
import typing
import zipfile
from collections.abc import Awaitable, Callable
from hashlib import md5
from io import BytesIO
from time import time

import aiohttp
from pydantic import AnyUrl, BaseModel
from pydantic.functional_serializers import PlainSerializer
from upath import UPath

logger = logging.getLogger(f"catalystcoop.{__name__}")


# A custom type that wraps AnyHttpUrl, but nicely serializes the URL as a string
Url = typing.Annotated[AnyUrl, PlainSerializer(lambda url: str(url), return_type=str)]

# The official fsspec deposition roots that hold real production data archives.
# Anywhere else (a scratch bucket, a local directory, etc.) is by definition a test
# location. The first entry is the default root used by the CLI.
PRODUCTION_FSSPEC_DEPOSITION_ROOTS = ("gs://archives.catalyst.coop",)
PRODUCTION_FSSPEC_DEPOSITION_ROOT = PRODUCTION_FSSPEC_DEPOSITION_ROOTS[0]


def is_production_deposition_path(source_path: str) -> bool:
    """Check whether an fsspec deposition path is under a production archive root.

    Used to make sure test or scratch depositions can never accidentally publish
    metadata to production Zenodo: anywhere other than one of the
    ``PRODUCTION_FSSPEC_DEPOSITION_ROOTS`` is treated as a test destination.

    A trailing slash is added before comparing so that the match respects path
    boundaries: ``gs://archives.catalyst.coop-evil`` is not under
    ``gs://archives.catalyst.coop``.
    """
    return f"{source_path.rstrip('/')}/".startswith(
        tuple(f"{root}/" for root in PRODUCTION_FSSPEC_DEPOSITION_ROOTS)
    )


USER_AGENT = (
    "pudl-archiver/1.0 (+https://github.com/catalyst-cooperative/pudl-archiver; "
    "pudl@catalyst.coop)"
)
"""Identifies the archiver, and says how to reach us, to the servers we download from."""


async def retry_async(
    async_func: Callable[..., Awaitable[typing.Any]],
    args: list | None = None,
    kwargs: dict | None = None,
    retry_count: int = 7,
    retry_base_s: int = 2,
    retry_on: tuple[type[Exception], ...] = (aiohttp.ClientError, asyncio.TimeoutError),
):
    """Retry a function that returns a coroutine, with exponential backoff.

    Args:
        async_func: the function to retry.
        args: a list of args to pass in to the retried function.
        kwargs: a dictionary of kwargs to pass into the retried function.
        retry_count: how many total tries to make.
        retry_base_s: how many seconds to wait the first time we retry.
        retry_on: the Exception subclasses to retry on. Defaults to ClientError
            and TimeoutError because that's what aiohttp.ClientSession.request
            and the various .read()/.text() methods on aiohttp.ClientResponse
            can throw.
    """
    if args is None:
        args = []
    if kwargs is None:
        kwargs = {}
    last_failure_s = time()
    # ten minutes (the timeout threshold) plus our max retry delay
    max_delay_s = (10 * 60) + retry_base_s * 2**retry_count
    try_count = 0
    while try_count < retry_count:
        try_count += 1
        # try count is 1 indexed for logging clarity
        coro = async_func(*args, **kwargs)
        try:
            return await coro
        except retry_on as e:
            if try_count == retry_count:
                raise
            current_failure_s = time()
            if (current_failure_s - last_failure_s) > max_delay_s:
                try_count = 1
            last_failure_s = current_failure_s
            retry_delay_s = retry_base_s * 2 ** (try_count - 1)
            logger.info(
                f"Error while executing {coro} (try #{try_count}, retry in {retry_delay_s}s): {type(e)} - {e}"
            )
            await asyncio.sleep(retry_delay_s)
    return None


def add_to_archive_stable_hash(archive: zipfile.ZipFile, filename, data: bytes):
    """Add a file to a ZIP archive in a way that makes the hash deterministic.

    ZIP files include some datetime metadata that changes based on when you add
    the file to the archive. This makes their hashes inherently unstable.

    We set the datetime to the earliest possible ZIP datetime, 1980-01-01 (not
    1970! just a quirk of ZIP) to make the hashes stable.
    """
    info = zipfile.ZipInfo(
        filename=filename,
        # Set fixed date to enable hash comparisons between archives
        date_time=(1980, 1, 1, 0, 0, 0),
    )
    # default is ZIP_STORED, which means "uncompressed"
    # also this can't be set in the constructor as of 2024-02-09
    info.compress_type = zipfile.ZIP_DEFLATED
    archive.writestr(info, data)


Depositors = typing.Literal["zenodo", "fsspec"]


class RunSettings(BaseModel):
    """Settings for an archive run taken from CLI options."""

    initialize: bool = False
    only_years: list[int] | None = []
    summary_file: str | None = None
    clobber_unchanged: bool = False
    auto_publish: bool = False
    refresh_metadata: bool = False
    depositor: Depositors = "zenodo"
    depositor_args: dict[str, typing.Any] = {}
    retry_run: str | None = None
    max_run_minutes: float | None = None


def compute_md5(file_path: UPath) -> str:
    """Compute an md5 checksum to compare to files in zenodo deposition."""
    hash_md5 = md5()  # noqa: S324
    with file_path.open(mode="rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)

    return hash_md5.hexdigest()


def is_html_file(fileobj: BytesIO) -> bool:
    """Check the first 30 bytes of a file to see if there's an HTML header hiding in there."""
    fileobj.seek(0)
    header = fileobj.read(30).lower().strip()
    fileobj.seek(0)
    return b"<!doctype html" in header
