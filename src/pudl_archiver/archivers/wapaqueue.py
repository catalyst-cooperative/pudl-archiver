"""Archive the Western Area Power Administration's interconnection queue postings.

The Western Area Power Administration (WAPA) is a federal power marketing
administration. Each of its regions has its own Open Access Same-Time Information
System (OASIS) site, hosted by Open Access Technology International (OATI). Two regions
post generator interconnection queues there, as PDFs:

- Desert Southwest (provider code WALC): the generator interconnection queue, a separate
  queue for the Mead-Phoenix Project (MPP), and quarterly statistics on withdrawals from
  the queue (counts of requests, not a list of them).
- Sierra Nevada (provider code WASN): one public interconnection queue, which includes
  withdrawn requests and requests to connect lines and loads as well as generators.

When the menus were surveyed in December 2026, the Rocky Mountain (WACM) and Upper Great
Plains (WAUW and WAUE) sites listed no interconnection queue, so they are not archived.

In each region's document menu the queues are the documents in one folder whose titles
contain the word "Queue". They are chosen by title rather than by file name because
some file names carry a date, such as Public_Interconnection_Queue_06-30-26.pdf, and
change with each posting. Each PDF is archived exactly as published.

The code that reads an OATI OASIS site is shared with other providers' archivers, in
:mod:`pudl_archiver.archivers.oati`.
"""

import re
from dataclasses import dataclass

from pudl_archiver.archivers.classes import ArchiveAwaitable
from pudl_archiver.archivers.oati import (
    OatiOasisArchiver,
    find_folder,
    page_url,
    slug,
)

QUEUE_TITLE_PATTERN = re.compile(r"\bqueue\b", re.IGNORECASE)


@dataclass(frozen=True)
class Region:
    """One WAPA region's OASIS site."""

    provider: str
    """The region's OASIS provider code."""
    name: str
    """The region's name, used as its partition."""
    folder: str
    """The menu folder that holds the region's interconnection queues."""


REGIONS = (
    Region("WALC", "desert-southwest", "Large Generation Interconnection"),
    Region("WASN", "sierra-nevada", "Generator Interconnection"),
)


def queue_documents(tree: dict, region: Region) -> dict[str, str]:
    """List the addresses of a region's queue documents, keyed by partition name.

    Each document's partition is its menu title: "LGI Queue Withdrawals" becomes
    "lgi-queue-withdrawals".
    """
    folder = find_folder(tree.get("children"), region.folder)
    if folder is None:
        raise RuntimeError(
            f"No '{region.folder}' folder in the {region.provider} OASIS menu; its "
            "layout may have changed."
        )

    documents: dict[str, str] = {}
    for node in folder.get("children") or []:
        title = (node.get("textValue") or "").strip()
        if not node.get("leaf") or not QUEUE_TITLE_PATTERN.search(title):
            continue
        partition = slug(title)
        if partition in documents:
            raise RuntimeError(
                f"Two {region.provider} documents would share the partition "
                f"{partition!r}."
            )
        documents[partition] = page_url(node)

    if not documents:
        raise RuntimeError(
            f"No queue documents found in the {region.provider} '{region.folder}' "
            "folder."
        )
    return documents


class WapaQueueArchiver(OatiOasisArchiver):
    """WAPA generator interconnection queue archiver."""

    name = "wapaqueue"

    async def get_resources(self) -> ArchiveAwaitable:
        """Download every queue document in each region's OASIS menu."""
        await self.start_browser()

        for region in REGIONS:
            documents = queue_documents(
                await self.get_menu_tree(region.provider), region
            )
            self.logger.info(
                f"Found WAPA {region.name} queue documents: {sorted(documents)}"
            )
            for partition, url in documents.items():
                yield self.get_document(
                    f"{self.name}-{region.name}-{partition}.zip",
                    url,
                    {"region": region.name, "queue": partition},
                )

    def check_document(self, url: str, body: bytes) -> None:
        """Raise an error if a document is not a PDF.

        The documents are zipped, and the archiver's own checks do not look at the type
        of a file inside a zip, so an error page sent in place of a queue would
        otherwise be archived as if it were the queue.
        """
        if not body.startswith(b"%PDF-"):
            raise RuntimeError(f"Document {url} is not a PDF.")
