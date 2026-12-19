"""
Shared stealth browser factory for Datitos Ñam scrapers.

Uses Camoufox (anti-detect Firefox fork driven via Playwright) by default for
native C++-level fingerprint spoofing and human-like input against WAFs
(Cloudflare, Akamai, etc.). Automatically falls back to Playwright Chromium
if Camoufox is not installed, its binary has not been fetched, or
SCRAPER_BROWSER_ENGINE=chromium is set.
"""
from __future__ import annotations

import inspect
import logging
import os
import platform
from contextlib import contextmanager
from typing import Iterator, Optional, Tuple

logger = logging.getLogger(__name__)

DEFAULT_CHROMIUM_ARGS = [
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--disable-dev-shm-usage",
    "--disable-blink-features=AutomationControlled",
    "--disable-infobars",
    "--disable-extensions",
    "--disable-gpu",
    "--ignore-certificate-errors",
]

DEFAULT_FALLBACK_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


@contextmanager
def open_stealth_browser(
    *,
    headless: bool = True,
    humanize: bool | float = True,
    locale: str = "es-CL",
    window: Optional[Tuple[int, int]] = None,
    engine: Optional[str] = None,
    chromium_args: Optional[list[str]] = None,
) -> Iterator[Tuple[object, str]]:
    """
    Context manager yielding ``(browser, engine_name)`` where ``engine_name``
    is ``"camoufox"`` or ``"chromium"``.
    """
    selected = (engine or os.getenv("SCRAPER_BROWSER_ENGINE", "camoufox")).strip().lower()

    if selected == "camoufox":
        cm = None
        browser = None
        try:
            from camoufox.sync_api import Camoufox
            from camoufox.addons import DefaultAddons
            from camoufox import utils as camoufox_utils
            from playwright.sync_api import Browser as SyncBrowser

            # Compatibility shim: camoufox 0.5.x injects media defaults (e.g. 'contrast')
            # that older Playwright releases (<1.47, such as Airflow's 1.40.0) do not accept.
            stock_defaults = getattr(camoufox_utils, "STOCK_MEDIA_DEFAULTS", None)
            if isinstance(stock_defaults, dict):
                supported = set(inspect.signature(SyncBrowser.new_context).parameters.keys())
                for opt in list(stock_defaults.keys()):
                    if opt not in supported:
                        stock_defaults.pop(opt, None)

            sys_os = platform.system().lower()
            host_os = "macos" if sys_os == "darwin" else ("windows" if sys_os == "windows" else "linux")
            launch_kwargs: dict = {
                "headless": headless,
                "humanize": humanize,
                "locale": locale,
                "os": host_os,
                "exclude_addons": [DefaultAddons.UBO],
            }
            if window is not None:
                launch_kwargs["window"] = window

            cm = Camoufox(**launch_kwargs)
            browser = cm.__enter__()
            logger.info(
                "[browser_factory] Launched Camoufox (headless=%s, humanize=%s, locale=%s)",
                headless,
                humanize,
                locale,
            )
        except Exception as exc:
            logger.warning(
                "[browser_factory] Camoufox unavailable (%s: %s). Falling back to Playwright Chromium.",
                type(exc).__name__,
                exc,
            )
            if cm is not None:
                try:
                    cm.__exit__(type(exc), exc, exc.__traceback__)
                except Exception:
                    pass
            browser = None

        if browser is not None:
            exc_info = (None, None, None)
            try:
                yield browser, "camoufox"
            except BaseException as exc:
                exc_info = (type(exc), exc, exc.__traceback__)
                raise
            finally:
                cm.__exit__(*exc_info)
            return

    from playwright.sync_api import sync_playwright

    args = chromium_args if chromium_args is not None else list(DEFAULT_CHROMIUM_ARGS)
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=headless, args=args)
        logger.info("[browser_factory] Launched Playwright Chromium fallback (headless=%s)", headless)
        try:
            yield browser, "chromium"
        finally:
            try:
                browser.close()
            except Exception:
                pass


def create_stealth_context(
    browser,
    engine: str,
    *,
    viewport: Optional[dict] = None,
    locale: str = "es-CL",
    timezone_id: str = "America/Santiago",
    user_agent: Optional[str] = None,
    extra_http_headers: Optional[dict] = None,
    init_script: Optional[str] = None,
):
    """
    Create a Playwright BrowserContext configured appropriately for the active engine.

    For Camoufox, avoids overriding the User-Agent or injecting Chromium-only
    JS patches so Firefox's native C++ fingerprint stays consistent.
    """
    ctx_kwargs: dict = {
        "locale": locale,
        "timezone_id": timezone_id,
    }
    if viewport is not None:
        ctx_kwargs["viewport"] = viewport
    if extra_http_headers:
        ctx_kwargs["extra_http_headers"] = extra_http_headers

    if engine == "camoufox":
        return browser.new_context(**ctx_kwargs)

    ctx_kwargs["user_agent"] = user_agent or DEFAULT_FALLBACK_USER_AGENT
    context = browser.new_context(**ctx_kwargs)
    if init_script:
        context.add_init_script(init_script)
    return context
