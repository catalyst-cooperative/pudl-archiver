import zipfile

import pytest

from pudl_archiver.archivers.wapaqueue import (
    REGIONS,
    WapaQueueArchiver,
    queue_documents,
)

WALC, WASN = REGIONS
DOCS = "https://www.oasis.oati.com/woa/docs"


def document(provider: str, title: str, file_name: str) -> dict:
    """Build a menu entry for one document, shaped like the OASIS menu's JSON."""
    url = f"{DOCS}/{provider}/{provider}docs/{file_name}"
    return {
        "textValue": title,
        "FileName": file_name,
        "leaf": True,
        "children": None,
        "text": (
            f"<span title='{title}'>{title}</span>"
            f'<div class="popup" onclick="CopyToClipboard(this,\'{url}\')"></div>'
        ),
    }


def folder(title: str, children: list[dict]) -> dict:
    """Build a menu folder, shaped like the OASIS menu's JSON."""
    return {"textValue": title, "FileName": None, "leaf": False, "children": children}


# The interconnection entries of both menus, as they stood in December 2026.
WALC_MENU = {
    "children": [
        folder(
            "Large Generation Interconnection",
            [
                document("WALC", "LGI Lead Times", "LGI_Lead_Times.pdf"),
                document("WALC", "LGI Queue", "LGI_Queue.pdf"),
                document(
                    "WALC",
                    "LGI Queue Withdrawals",
                    "LGI_Withdrawl_WALC_2024_1028.pdf",
                ),
                document(
                    "WALC", "Large Generation Interconnection", "WALC_LGIC_(1).pdf"
                ),
                document("WALC", "MPP LGI Queue", "MPP_LGI_Queue.pdf"),
                document("WALC", "MPP LGIP", "Mead_Phx_LGIP_091409.pdf"),
            ],
        )
    ]
}
WASN_MENU = {
    "children": [
        folder(
            "Interconnection Requests",
            [
                folder(
                    "Generator Interconnection",
                    [
                        document(
                            "WASN",
                            "Interconnection Queue",
                            "Public_Interconnection_Queue_06-30-26.pdf",
                        )
                    ],
                )
            ],
        ),
        folder(
            "Transmission Queue",
            [
                document(
                    "WASN",
                    "Transmission Queue",
                    "Copy_of_SNR_Trans_Queue_-_12-3-2018.pdf",
                )
            ],
        ),
    ]
}


def test_queue_documents_desert_southwest():
    base = f"{DOCS}/WALC/WALCdocs"
    assert queue_documents(WALC_MENU, WALC) == {
        "lgi-queue": f"{base}/LGI_Queue.pdf",
        "lgi-queue-withdrawals": f"{base}/LGI_Withdrawl_WALC_2024_1028.pdf",
        "mpp-lgi-queue": f"{base}/MPP_LGI_Queue.pdf",
    }


def test_queue_documents_sierra_nevada_skips_the_transmission_queue():
    assert queue_documents(WASN_MENU, WASN) == {
        "interconnection-queue": (
            f"{DOCS}/WASN/WASNdocs/Public_Interconnection_Queue_06-30-26.pdf"
        )
    }


def test_queue_documents_fails_if_the_folder_is_missing():
    with pytest.raises(RuntimeError, match="No 'Generator Interconnection' folder"):
        queue_documents({"children": [folder("Rates", [])]}, WASN)


def test_queue_documents_fails_if_the_folder_has_no_queue():
    tree = {
        "children": [
            folder(
                "Large Generation Interconnection",
                [document("WALC", "MPP LGIP", "Mead_Phx_LGIP_091409.pdf")],
            )
        ]
    }
    with pytest.raises(RuntimeError, match="No queue documents found"):
        queue_documents(tree, WALC)


def test_queue_documents_rejects_two_documents_with_the_same_partition():
    tree = {
        "children": [
            folder(
                "Large Generation Interconnection",
                [
                    document("WALC", "LGI Queue", "LGI_Queue.pdf"),
                    document("WALC", "LGI  Queue", "LGI_Queue_2.pdf"),
                ],
            )
        ]
    }
    with pytest.raises(RuntimeError, match="share the partition 'lgi-queue'"):
        queue_documents(tree, WALC)


@pytest.mark.asyncio
async def test_get_resources_archives_both_regions(mocker):
    menus = {"WALC": WALC_MENU, "WASN": WASN_MENU}
    pdf = b"%PDF-1.7 as published"

    archiver = WapaQueueArchiver(mocker.AsyncMock())
    mocker.patch.object(archiver, "start_browser")
    mocker.patch.object(archiver, "get_menu_tree", side_effect=menus.get)
    mocker.patch.object(archiver, "fetch_page", return_value=(200, pdf))

    resources = [await res async for res in archiver.get_resources()]

    assert {r.local_path.name: r.partitions for r in resources} == {
        "wapaqueue-desert-southwest-lgi-queue.zip": {
            "region": "desert-southwest",
            "queue": "lgi-queue",
        },
        "wapaqueue-desert-southwest-lgi-queue-withdrawals.zip": {
            "region": "desert-southwest",
            "queue": "lgi-queue-withdrawals",
        },
        "wapaqueue-desert-southwest-mpp-lgi-queue.zip": {
            "region": "desert-southwest",
            "queue": "mpp-lgi-queue",
        },
        "wapaqueue-sierra-nevada-interconnection-queue.zip": {
            "region": "sierra-nevada",
            "queue": "interconnection-queue",
        },
    }
    for resource in resources:
        with zipfile.ZipFile(resource.local_path) as archive:
            (name,) = archive.namelist()
            assert archive.read(name) == pdf


@pytest.mark.asyncio
async def test_an_error_page_is_not_archived_as_a_queue(mocker):
    archiver = WapaQueueArchiver(mocker.AsyncMock())
    mocker.patch.object(
        archiver, "fetch_page", return_value=(200, b"<html>Sorry</html>")
    )
    with pytest.raises(RuntimeError, match="is not a PDF"):
        await archiver.get_document(
            "wapaqueue-x.zip", f"{DOCS}/WALC/WALCdocs/LGI_Queue.pdf", {"queue": "x"}
        )
