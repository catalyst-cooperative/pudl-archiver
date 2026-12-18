"""Utilities for working with the ferc online web app which serves DBF and historical EQR data."""

import logging
from pathlib import Path
from typing import Any, Literal

from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Page, async_playwright
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from pudl_archiver.archivers.classes import ResourceInfo
from pudl_archiver.archivers.ferc.blocking import (
    FercBlockedError,
    blocked_message,
    describe_block,
)

logger = logging.getLogger(f"catalystcoop.{__name__}")


async def _raise_if_blocked(
    page: Page, status: int | None = None, headers: dict[str, str] | None = None
) -> None:
    """Raise FercBlockedError if the page we are looking at is FERC's firewall.

    A page which is blocked has none of the links we are waiting for, so the symptom
    is a timeout. Look at what the page actually says.
    """
    try:
        text = f"{await page.title()}\n{(await page.content())[:8192]}"
    except PlaywrightError:
        text = ""
    reason = describe_block(status=status, headers=headers, text=text)
    if reason:
        raise FercBlockedError(blocked_message(page.url, reason))


async def get_resources_for_form(
    ferc_form: Literal["1", "2", "6", "60"],
    years: list[int],
    partitions_base: dict[str, Any],
    download_directory: Path,
) -> list[ResourceInfo]:
    """Download a resource for each year of a form from the ferc online app."""
    logger.info(f"Downloading the following years for ferc{ferc_form}: {years}")
    if not years:
        # Don't depend on the website being up if there's nothing to download
        return []
    async with async_playwright() as pw:
        browser = await pw.webkit.launch(headless=True)
        context = await browser.new_context()
        page = await context.new_page()
        response = await page.goto("https://forms.ferc.gov/")
        if response is not None:
            await _raise_if_blocked(page, response.status, response.headers)

        # Navigate to form specific page
        try:
            await page.get_by_role("link", name=f"Form {ferc_form} Data").click()
        except PlaywrightTimeoutError:
            await _raise_if_blocked(page)
            raise

        # Loop through all years and download
        resources = []
        for year in years:
            logger.info(f"Attempting to download ferc{ferc_form} {year}")
            try:
                async with page.expect_download() as download_info:
                    name = "2021 Q1 & Q2" if year == 2021 else str(year)
                    await page.get_by_role("link", name=name, exact=True).click()
                download = await download_info.value
            except PlaywrightTimeoutError:
                await _raise_if_blocked(page)
                raise
            download_path = download_directory / f"ferc{ferc_form}-{year}.zip"
            await download.save_as(download_path)
            resources.append(
                ResourceInfo(
                    local_path=download_path,
                    partitions=partitions_base | {"year": year},
                )
            )
        return resources
