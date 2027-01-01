"""Shared code for archiving documents posted on OATI-hosted OASIS sites.

Many transmission providers' Open Access Same-Time Information System (OASIS) sites are
hosted by Open Access Technology International (OATI) and run the same software. Each
provider has a code (PacifiCorp's is PPW), and its documents, including any generator
interconnection queues, are listed in a menu on its OASIS home page.

The site is read with a headless browser, for two reasons. The document menu is built
in the browser from a JSON request (``HomePage/GetData``) that the OASIS application
answers only for real browsers; other HTTP clients receive HTTP 403. And OATI's
certificate chain for www.oasis.oati.com is not trusted by Python's or Chromium's
default trust stores, so the browser skips certificate checks. To limit what that
allows, only HTTPS addresses on the OATI host are accepted from the menu, and a page
that loads from any other host is rejected.

An archiver for one provider subclasses :class:`OatiOasisArchiver`. It loads the menu
with :meth:`OatiOasisArchiver.get_menu_tree`, chooses the documents it wants, takes each
one's address with :func:`page_url`, and downloads and zips each one with
:meth:`OatiOasisArchiver.get_document`.
"""

import re
from io import BytesIO
from urllib.parse import urlparse

from playwright.async_api import Browser, BrowserContext, Playwright, async_playwright
from playwright.async_api import Error as PlaywrightError

from pudl_archiver.archivers.classes import AbstractDatasetArchiver, ResourceInfo
from pudl_archiver.utils import retry_async

OASIS_HOST = "www.oasis.oati.com"
MENU_DATA_PATH = "/HomePage/GetData"
PAGE_TIMEOUT_MS = 10 * 60 * 1000
"""Ten minutes, as for the other Playwright downloads and the aiohttp session.

Some pages take far longer than Playwright's 30-second default to load: the withdrawn
archive of PacifiCorp's serial queue (pacificorplgiaqw.htm) lists every withdrawn
request.
"""

COPY_URL_PATTERN = re.compile(r"CopyToClipboard\(this,'([^']+)'\)")
"""Each menu entry's full address appears in its copy-to-clipboard button."""


def menu_page_url(provider: str) -> str:
    """Return the address of a provider's OASIS home page, which loads its menu."""
    return (
        f"https://{OASIS_HOST}/webSmartOASIS/HomePage"
        f"?ProviderName={provider}&Homepage=1"
    )


def find_folder(nodes: list[dict] | None, name: str) -> dict | None:
    """Search the menu tree, depth first, for the folder with this name."""
    for node in nodes or []:
        if node.get("textValue") == name and not node.get("leaf"):
            return node
        found = find_folder(node.get("children"), name)
        if found is not None:
            return found
    return None


def validate_url(url: str, source: str) -> str:
    """Check that an address is an HTTPS page on the OASIS site, and return it.

    This is the one check on where the archiver may go. It is applied twice: to each
    address taken from the menu (:func:`page_url`), and to the address each page
    finally loads from, after any redirects
    (:meth:`OatiOasisArchiver.fetch_page`). It matters because the browser skips
    certificate checks for OATI's host.

    Args:
        url: the address to check.
        source: where the address came from, for the error message.
    """
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != OASIS_HOST:
        raise RuntimeError(f"{source} is off the OASIS site: {url}")
    return url


def page_url(node: dict) -> str:
    """Return a menu entry's address, after validating it.

    The address must pass :func:`validate_url` and must end in the file name the menu
    gives for the entry.
    """
    title = node.get("textValue") or ""
    match = COPY_URL_PATTERN.search(node.get("text") or "")
    if match is None:
        raise RuntimeError(f"No address found for menu entry {title!r}.")
    url = validate_url(match.group(1), f"Menu entry {title!r}")

    file_name = node.get("FileName")
    if file_name and not urlparse(url).path.endswith(f"/{file_name}"):
        raise RuntimeError(
            f"Menu entry {title!r}: address {url} does not match file {file_name}."
        )
    return url


def slug(text: str) -> str:
    """Lower-case a menu title and join its words with hyphens."""
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


class OatiOasisArchiver(AbstractDatasetArchiver):
    """Base class for archivers of documents on an OATI-hosted OASIS site."""

    concurrency_limit = 1  # A handful of small files; no need to hurry the server.

    # Set by start_browser; None until then, so cleanup is safe if starting fails.
    playwright: Playwright | None = None
    browser: Browser | None = None
    browser_context: BrowserContext | None = None

    async def start_browser(self) -> None:
        """Start a headless browser that skips OATI's unverifiable certificate.

        Every page load and wait in the browser uses :data:`PAGE_TIMEOUT_MS`.
        """
        self.playwright = await async_playwright().start()
        self.browser = await self.playwright.chromium.launch()
        self.browser_context = await self.browser.new_context(ignore_https_errors=True)
        self.browser_context.set_default_timeout(PAGE_TIMEOUT_MS)

    async def after_download(self) -> None:
        """Close the browser once every page has been downloaded."""
        if self.browser is not None:
            await self.browser.close()
        if self.playwright is not None:
            await self.playwright.stop()

    async def get_menu_tree(self, provider: str) -> dict:
        """Load a provider's OASIS home page and return the menu it requests."""
        page = await self.browser_context.new_page()
        try:
            async with page.expect_response(
                lambda response: MENU_DATA_PATH in response.url
            ) as response_info:
                await page.goto(menu_page_url(provider))
            response = await response_info.value
            if response.status != 200:
                raise RuntimeError(
                    f"OASIS menu request returned HTTP {response.status}."
                )
            return await response.json()
        finally:
            await page.close()

    async def fetch_page(self, url: str) -> tuple[int, bytes]:
        """Download a page from the OATI OASIS site, returning its status and contents.

        Documents are static files, so they are downloaded with the browser context's
        request client rather than opened in a browser tab. A page opened in a tab can
        only return its body while Chromium's DevTools still holds it, and DevTools
        keeps a limited amount per response: the withdrawn archive of PacifiCorp's
        serial queue (pacificorplgiaqw.htm) is over 50 MB, so its body was evicted before it
        could be read ("Request content was evicted from inspector cache"). The request
        client shares the context's settings, including the skipped certificate check,
        follows redirects, and returns the body exactly as the server sent it.

        The page must finish on the OASIS site; a redirect elsewhere is rejected by
        :func:`validate_url`.
        """
        response = await retry_async(
            self.browser_context.request.get,
            args=[url],
            kwargs={"timeout": PAGE_TIMEOUT_MS},
            retry_on=(PlaywrightError,),
        )
        try:
            validate_url(response.url, f"Document {url} redirected, and its target")
            return response.status, await response.body()
        finally:
            await response.dispose()

    async def get_document(
        self, zip_name: str, url: str, partitions: dict[str, str]
    ) -> ResourceInfo:
        """Download one document and zip it, keeping the original file unchanged."""
        status, body = await self.fetch_page(url)
        if status != 200:
            raise RuntimeError(f"Document {url} returned HTTP {status}.")
        self.check_document(url, body)

        filename = url.rsplit("/", 1)[-1]
        zip_path = self.download_directory / zip_name
        self.add_to_archive(zip_path=zip_path, filename=filename, blob=BytesIO(body))
        return ResourceInfo(local_path=zip_path, partitions=partitions)

    def check_document(self, url: str, body: bytes) -> None:
        """Raise an error if a document is not what it should be.

        Accepts everything by default; override it to check the format.
        """
