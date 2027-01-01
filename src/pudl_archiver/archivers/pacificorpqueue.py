"""Archive PacifiCorp's generation interconnection queue postings.

PacifiCorp publishes its generator interconnection queues on its Open Access
Same-Time Information System (OASIS) site, which is hosted by Open Access Technology
International (OATI). Each queue is a static HTML page in the "Generation
Interconnection" folder of the OASIS document menu: one page per cluster study under
"Cluster Queues", and one or more pages in each of the other queue folders (Serial,
Surplus, Provisional, Fast Track, and so on). The Serial Queue folder also holds
archive pages listing requests that were withdrawn, went into service, or have an
executed agreement but are not yet in service. Each page is archived exactly as
published.

The code that reads an OATI OASIS site is shared with other providers' archivers, in
:mod:`pudl_archiver.archivers.oati`.

Each page is saved as the bytes the server sent, not as the browser's rendering of it.

The archiver works in three steps, and the module is laid out in the same order:

1. Find the queue pages. :meth:`OatiOasisArchiver.get_menu_tree` loads the OASIS menu,
   and :func:`queue_pages` walks it to list the queue pages, keyed by partition.
2. Validate and name them. :func:`page_url` takes each page's address from the menu and
   checks it with :func:`validate_url`; :func:`partition_name` and
   :func:`other_partition_name` turn menu titles into partition names.
3. Download them. :meth:`OatiOasisArchiver.get_document` downloads each page, checks
   that it did not redirect off the OASIS site, and zips it unchanged.
"""

import re

from pudl_archiver.archivers.classes import ArchiveAwaitable
from pudl_archiver.archivers.oati import (
    OatiOasisArchiver,
    find_folder,
    page_url,
    slug,
)

PROVIDER = "PPW"
"""PacifiCorp's OASIS provider code."""

GI_FOLDER = "Generation Interconnection"
CLUSTER_FOLDER = "Cluster Queues"
QUEUE_SUFFIX = " - Queue"
QUEUE_PAGE_PATTERN = re.compile(r"^pacificorp\w*\.htm$", re.IGNORECASE)
"""Queue pages outside the cluster folder are all named like pacificorplgiaq.htm."""


# Step 1: find the queue pages in the OASIS menu.


def folder_pages(folder: dict) -> list[tuple[str, dict]]:
    """List the queue pages in one folder of Generation Interconnection."""
    name = (folder.get("textValue") or "").strip()
    # The cluster folder contains multiple queue links, one per cluster study, each
    # titled "<cluster> - Queue". The other folders are expected to contain one queue
    # link each, matched by file name rather than title; the exception is Serial Queue,
    # which also holds its archive pages.
    is_cluster = name == CLUSTER_FOLDER
    if not is_cluster and not name.endswith("Queue"):
        return []
    pages = []
    for node in folder.get("children") or []:
        if not node.get("leaf"):
            continue
        title = (node.get("textValue") or "").strip()
        if is_cluster and title.endswith(QUEUE_SUFFIX):
            pages.append((partition_name(title), node))
        elif not is_cluster and QUEUE_PAGE_PATTERN.match(node.get("FileName") or ""):
            pages.append((other_partition_name(name, title), node))
    return pages


def queue_pages(tree: dict) -> dict[str, str]:
    """List the queue pages in the OASIS menu, keyed by partition name.

    Takes every "<cluster> - Queue" page in the Cluster Queues folder, and every
    pacificorp*.htm page in the other folders of Generation Interconnection whose names
    end in "Queue". Applications, studies and other documents are skipped. Each page's
    address is validated with :func:`page_url` before it is returned.
    """
    gi = find_folder(tree.get("children"), GI_FOLDER)
    if gi is None:
        raise RuntimeError(
            f"No '{GI_FOLDER}' folder in the OASIS menu; its layout may have changed."
        )

    found = [
        entry
        for folder in gi.get("children") or []
        if not folder.get("leaf")
        for entry in folder_pages(folder)
    ]

    # Loop through entries and add to pages with corresponding partition,
    # checking that no two queue pages share identical partitions.
    pages: dict[str, str] = {}
    for partition, node in found:
        if partition in pages:
            raise RuntimeError(
                f"Two queue pages would share the partition {partition!r}."
            )
        pages[partition] = page_url(node)

    if not pages:
        raise RuntimeError(f"No queue pages found in the '{GI_FOLDER}' folder.")
    return pages


# Step 2: name each page's partition. Its address is validated by page_url.


def partition_name(title: str) -> str:
    """Turn a cluster queue's menu title into a partition name.

    For example, "Cluster Study 4 - Queue" becomes "cluster-study-4".
    """
    return slug(title.removesuffix(QUEUE_SUFFIX))


def other_partition_name(folder: str, title: str) -> str:
    """Name a page in one of the other queue folders.

    A folder's main page takes the folder's name: "Serial Queue" > "Generation
    Interconnection Queue" becomes "serial". Other pages add their own title:
    "Serial Queue" > "Archive - Withdrawn" becomes "serial-archive-withdrawn".
    """
    base = slug(folder.removesuffix(" Queue"))
    if title.endswith("Queue"):
        return base
    return f"{base}-{slug(title)}"


# Step 3: download each page (the archiver class below).


class PacifiCorpQueueArchiver(OatiOasisArchiver):
    """PacifiCorp generation interconnection queue archiver."""

    name = "pacificorpqueue"
    allowed_file_rel_diff = (
        0.5  # A single update can move many requests between clusters, so allow
    )
    # larger changes in page size than the default before flagging them.

    async def get_resources(self) -> ArchiveAwaitable:
        """Download every queue page listed in the OASIS menu."""
        await self.start_browser()

        # Steps 1 and 2: find the queue pages in the menu, validate their addresses
        # and name their partitions.
        pages = queue_pages(await self.get_menu_tree(PROVIDER))
        self.logger.info(f"Found PacifiCorp queue pages: {sorted(pages)}")

        # Step 3: download each page.
        for partition, url in pages.items():
            yield self.get_document(
                f"{self.name}-{partition}.zip", url, {"queue": partition}
            )
