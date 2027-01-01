import zipfile

import pytest

from pudl_archiver.archivers.oati import (
    PAGE_TIMEOUT_MS,
    OatiOasisArchiver,
    menu_page_url,
    validate_url,
)

BASE = "https://www.oasis.oati.com/woa/docs/PPW/PPWdocs"


@pytest.fixture
def archiver(mocker):
    """An archiver with only what the base class provides."""
    # Overriding the abstract method on the class itself, rather than in a subclass,
    # keeps a test-only archiver out of the list of real ones.
    mocker.patch.object(OatiOasisArchiver, "__abstractmethods__", frozenset())
    mocker.patch.object(OatiOasisArchiver, "name", "example", create=True)
    return OatiOasisArchiver(mocker.AsyncMock())


def test_menu_page_url():
    assert menu_page_url("WALC") == (
        "https://www.oasis.oati.com/webSmartOASIS/HomePage?ProviderName=WALC&Homepage=1"
    )


@pytest.mark.asyncio
async def test_get_menu_tree_loads_the_providers_menu(mocker, archiver):
    tree = {"success": True, "children": []}
    response = mocker.Mock(status=200, json=mocker.AsyncMock(return_value=tree))

    async def value():
        return response

    expected = mocker.AsyncMock()
    expected.__aenter__.return_value = mocker.Mock(value=value())
    expected.__aexit__.return_value = False
    page = mocker.AsyncMock()
    page.expect_response = mocker.Mock(return_value=expected)
    archiver.browser_context = mocker.Mock(new_page=mocker.AsyncMock(return_value=page))

    assert await archiver.get_menu_tree("WALC") == tree
    page.goto.assert_awaited_once_with(menu_page_url("WALC"))
    page.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_get_document_zips_the_file_unchanged(mocker, archiver):
    mocker.patch.object(archiver, "fetch_page", return_value=(200, b"as published"))

    resource = await archiver.get_document(
        "example-a.zip", f"{BASE}/a.htm", {"queue": "a"}
    )

    assert resource.partitions == {"queue": "a"}
    assert resource.local_path.name == "example-a.zip"
    with zipfile.ZipFile(resource.local_path) as archive:
        assert archive.namelist() == ["a.htm"]
        assert archive.read("a.htm") == b"as published"


@pytest.mark.asyncio
async def test_get_document_fails_if_the_file_is_missing(mocker, archiver):
    mocker.patch.object(archiver, "fetch_page", return_value=(404, b"Not Found"))

    with pytest.raises(RuntimeError, match="returned HTTP 404"):
        await archiver.get_document("example-a.zip", f"{BASE}/a.htm", {"queue": "a"})


def browser_returning(mocker, archiver, response):
    """Give the archiver a browser context whose requests return this response."""
    response.body = mocker.AsyncMock(return_value=b"<html>as published</html>")
    response.dispose = mocker.AsyncMock()
    archiver.browser_context = mocker.Mock()
    archiver.browser_context.request.get = mocker.AsyncMock(return_value=response)
    return archiver.browser_context


@pytest.mark.asyncio
async def test_fetch_page_keeps_the_bytes_the_server_sent(mocker, archiver):
    url = f"{BASE}/pacificorpcliaq4.htm"
    response = mocker.Mock(url=url, status=200)
    context = browser_returning(mocker, archiver, response)

    assert await archiver.fetch_page(url) == (200, b"<html>as published</html>")
    context.request.get.assert_awaited_once_with(url, timeout=PAGE_TIMEOUT_MS)
    response.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_fetch_page_does_not_open_a_browser_tab(mocker, archiver):
    # Bodies read from a tab are held in Chromium's DevTools cache, which evicts large
    # responses such as the withdrawn archive before they can be read.
    url = f"{BASE}/pacificorplgiaqw.htm"
    context = browser_returning(mocker, archiver, mocker.Mock(url=url, status=200))

    await archiver.fetch_page(url)
    context.new_page.assert_not_called()


@pytest.mark.asyncio
async def test_fetch_page_rejects_a_redirect_off_the_oasis_site(mocker, archiver):
    response = mocker.Mock(url="https://example.com/pacificorpcliaq4.htm", status=200)
    browser_returning(mocker, archiver, response)

    with pytest.raises(RuntimeError, match="redirected, and its target is off"):
        await archiver.fetch_page(f"{BASE}/pacificorpcliaq4.htm")
    response.body.assert_not_awaited()
    response.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_fetch_page_rejects_a_redirect_to_plain_http(mocker, archiver):
    plain = "http://www.oasis.oati.com/woa/docs/PPW/PPWdocs/pacificorpcliaq4.htm"
    response = mocker.Mock(url=plain, status=200)
    browser_returning(mocker, archiver, response)

    with pytest.raises(RuntimeError, match="redirected, and its target is off"):
        await archiver.fetch_page(f"{BASE}/pacificorpcliaq4.htm")
    response.body.assert_not_awaited()
    response.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com/pacificorpcliaq4.htm",
        "http://www.oasis.oati.com/woa/docs/PPW/PPWdocs/pacificorpcliaq4.htm",
        "https://www.oasis.oati.com.example.com/pacificorpcliaq4.htm",
        "/woa/docs/PPW/PPWdocs/pacificorpcliaq4.htm",
    ],
)
def test_validate_url_rejects_addresses_off_the_oasis_site(url):
    with pytest.raises(RuntimeError, match="The address is off the OASIS site"):
        validate_url(url, "The address")


def test_validate_url_returns_an_oasis_address_unchanged():
    url = f"{BASE}/pacificorplgiaqw.htm"
    assert validate_url(url, "The address") == url


@pytest.mark.asyncio
async def test_start_browser_allows_slow_pages(mocker, archiver):
    context = mocker.Mock()
    browser = mocker.Mock(new_context=mocker.AsyncMock(return_value=context))
    playwright = mocker.Mock()
    playwright.chromium.launch = mocker.AsyncMock(return_value=browser)
    starter = mocker.Mock(start=mocker.AsyncMock(return_value=playwright))
    mocker.patch(
        "pudl_archiver.archivers.oati.async_playwright",
        return_value=starter,
    )

    await archiver.start_browser()

    browser.new_context.assert_awaited_once_with(ignore_https_errors=True)
    context.set_default_timeout.assert_called_once_with(PAGE_TIMEOUT_MS)
    assert PAGE_TIMEOUT_MS > 30_000  # Longer than Playwright's default.


@pytest.mark.asyncio
async def test_after_download_is_safe_if_the_browser_never_started(archiver):
    await archiver.after_download()
