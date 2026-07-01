"""
Local Prefect 3.x PDF workflow.

Dependencies:
    pip install "prefect>=3" requests beautifulsoup4

Local setup:
    1. Start the local Prefect server in one terminal:
           prefect server start
    2. Open the local UI:
           http://127.0.0.1:4200
    3. Run this script directly, or serve it as a local deployment:
           python3 local_prefect_pdf_workflow.py
           python3 local_prefect_pdf_workflow.py --serve

Required environment variables for OneDrive / Microsoft Graph:
    ONEDRIVE_CLIENT_ID
    ONEDRIVE_TENANT_ID
    ONEDRIVE_CLIENT_SECRET

One of these upload targets is also required:
    ONEDRIVE_DRIVE_ID       Uploads to /drives/{drive_id}
    ONEDRIVE_USER_ID        Uploads to /users/{user_id}/drive

Optional:
    ONEDRIVE_FOLDER_PATH    Destination folder path in OneDrive. Defaults to PrefectPDFUploads.
    TARGET_PDF_URL          Page to crawl for PDF links.
"""

from __future__ import annotations

import argparse
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Iterable
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret, String
from prefect.flow_runs import pause_flow_run
from prefect.input import RunInput
from requests import Response


SCRIPT_DIR = Path(__file__).resolve().parent
UNPREPARED_DIR = SCRIPT_DIR / "unprepared_data"
PREPARED_DIR = SCRIPT_DIR / "prepared_data"
ARCHIVE_DIR = SCRIPT_DIR / "prepared_data_archive"

DEFAULT_TARGET_URL = "https://example.com/forms"
DEFAULT_ONEDRIVE_FOLDER = "PrefectPDFUploads"
GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"
GRAPH_TOKEN_URL_TEMPLATE = (
    "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
)


class ManualPreparationApproval(RunInput):
    """Structured resume form shown in the local Prefect UI."""

    approved: bool
    notes: str = ""


def get_config_value(
    env_name: str,
    *,
    block_name: str | None = None,
    required: bool = True,
    default: str | None = None,
) -> str | None:
    """
    Read configuration from an environment variable first, then an optional
    Prefect Secret or String block.

    Secret blocks are best for credentials. String blocks are fine for non-secret
    configuration such as folder paths and target URLs.
    """
    env_value = os.getenv(env_name)
    if env_value:
        return env_value

    if block_name:
        for block_type in (Secret, String):
            try:
                block = block_type.load(block_name)
            except Exception:
                continue

            value = block.get() if hasattr(block, "get") else block.value
            if value:
                return value

    if required and default is None:
        raise RuntimeError(
            f"Missing required configuration: set {env_name}"
            + (f" or create Prefect block '{block_name}'." if block_name else ".")
        )

    return default


def ensure_success(response: Response, action: str) -> None:
    """Raise a useful error message for failed HTTP requests."""
    try:
        response.raise_for_status()
    except requests.HTTPError as exc:
        message = response.text[:1_000] if response.text else "<empty response body>"
        raise RuntimeError(f"{action} failed: {response.status_code} {message}") from exc


def discover_pdf_links(target_url: str) -> list[str]:
    """
    Placeholder web-crawling logic.

    Replace or extend this function with your site-specific scraping rules, such
    as pagination, authentication, form filters, or stricter URL matching.
    """
    response = requests.get(target_url, timeout=30)
    ensure_success(response, f"Fetch target page {target_url}")

    soup = BeautifulSoup(response.text, "html.parser")
    pdf_links: list[str] = []

    for anchor in soup.find_all("a", href=True):
        href = anchor["href"].strip()
        parsed_path = urlparse(href).path.lower()
        if parsed_path.endswith(".pdf"):
            pdf_links.append(urljoin(target_url, href))

    return sorted(set(pdf_links))


def safe_pdf_filename(pdf_url: str, fallback_index: int) -> str:
    """Build a local filename from a PDF URL."""
    parsed = urlparse(pdf_url)
    name = Path(parsed.path).name or f"download_{fallback_index}.pdf"
    if not name.lower().endswith(".pdf"):
        name = f"{name}.pdf"

    safe_name = "".join(
        character if character.isalnum() or character in "._-" else "_"
        for character in name
    )
    return safe_name or f"download_{fallback_index}.pdf"


@task(retries=3, retry_delay_seconds=30)
def scrape_pdfs(target_url: str = DEFAULT_TARGET_URL) -> list[str]:
    """
    Crawl a target page for PDF links and download them into ./unprepared_data.
    """
    logger = get_run_logger()
    UNPREPARED_DIR.mkdir(parents=True, exist_ok=True)

    logger.info("Discovering PDF links from %s", target_url)
    pdf_links = discover_pdf_links(target_url)
    logger.info("Discovered %s PDF link(s).", len(pdf_links))

    timestamp = datetime.now().strftime("%Y%m%d")
    downloaded_paths: list[str] = []

    for index, pdf_url in enumerate(pdf_links, start=1):
        filename = f"{timestamp}_{safe_pdf_filename(pdf_url, index)}"
        destination = UNPREPARED_DIR / filename

        logger.info("Downloading %s to %s", pdf_url, destination)
        response = requests.get(pdf_url, timeout=60)
        ensure_success(response, f"Download PDF {pdf_url}")

        destination.write_bytes(response.content)
        downloaded_paths.append(str(destination))

    logger.info("Saved %s PDF(s) to %s", len(downloaded_paths), UNPREPARED_DIR)
    return downloaded_paths


def get_graph_access_token() -> str:
    """
    Authenticate to Microsoft Graph with app-only client credentials.

    For delegated/personal OneDrive flows, replace this with your organization's
    preferred OAuth flow or Office365-REST-Python-Client authentication.
    """
    client_id = get_config_value(
        "ONEDRIVE_CLIENT_ID", block_name="onedrive-client-id"
    )
    tenant_id = get_config_value(
        "ONEDRIVE_TENANT_ID", block_name="onedrive-tenant-id"
    )
    client_secret = get_config_value(
        "ONEDRIVE_CLIENT_SECRET", block_name="onedrive-client-secret"
    )

    token_response = requests.post(
        GRAPH_TOKEN_URL_TEMPLATE.format(tenant_id=tenant_id),
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "https://graph.microsoft.com/.default",
            "grant_type": "client_credentials",
        },
        timeout=30,
    )
    ensure_success(token_response, "Microsoft Graph authentication")
    return token_response.json()["access_token"]


def graph_upload_url(folder_path: str, filename: str) -> str:
    """
    Build the Microsoft Graph upload URL.

    App-only client credentials usually upload to a specific drive or user's drive,
    not /me/drive. Set ONEDRIVE_DRIVE_ID when possible.
    """
    drive_id = get_config_value("ONEDRIVE_DRIVE_ID", required=False)
    user_id = get_config_value("ONEDRIVE_USER_ID", required=False)

    destination_path = f"{folder_path.strip('/')}/{filename}"

    if drive_id:
        return (
            f"{GRAPH_BASE_URL}/drives/{drive_id}"
            f"/root:/{destination_path}:/content"
        )

    if user_id:
        return (
            f"{GRAPH_BASE_URL}/users/{user_id}/drive"
            f"/root:/{destination_path}:/content"
        )

    raise RuntimeError(
        "Set ONEDRIVE_DRIVE_ID or ONEDRIVE_USER_ID for Microsoft Graph uploads."
    )


def archive_uploaded_file(path: Path) -> Path:
    """Move an uploaded PDF into a local archive folder."""
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    archive_path = ARCHIVE_DIR / path.name

    if archive_path.exists():
        suffix = datetime.now().strftime("%H%M%S")
        archive_path = ARCHIVE_DIR / f"{path.stem}_{suffix}{path.suffix}"

    shutil.move(str(path), archive_path)
    return archive_path


@task
def upload_prepared_pdfs_to_onedrive(
    folder_path: str = DEFAULT_ONEDRIVE_FOLDER,
    *,
    archive_after_upload: bool = True,
) -> list[str]:
    """
    Upload every PDF in ./prepared_data to OneDrive, then archive each successful
    local upload.
    """
    logger = get_run_logger()
    PREPARED_DIR.mkdir(parents=True, exist_ok=True)

    prepared_pdfs = sorted(PREPARED_DIR.glob("*.pdf"))
    if not prepared_pdfs:
        logger.warning("No prepared PDFs found in %s.", PREPARED_DIR)
        return []

    access_token = get_graph_access_token()
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/pdf",
    }

    uploaded_files: list[str] = []
    logger.info("Uploading %s prepared PDF(s) to OneDrive.", len(prepared_pdfs))

    for pdf_path in prepared_pdfs:
        logger.info("Uploading %s", pdf_path.name)
        upload_response = requests.put(
            graph_upload_url(folder_path, pdf_path.name),
            headers=headers,
            data=pdf_path.read_bytes(),
            timeout=120,
        )
        ensure_success(upload_response, f"Upload {pdf_path.name} to OneDrive")

        uploaded_files.append(pdf_path.name)

        if archive_after_upload:
            archive_path = archive_uploaded_file(pdf_path)
            logger.info("Archived uploaded file to %s", archive_path)
        else:
            pdf_path.unlink()
            logger.info("Deleted uploaded file %s", pdf_path)

    logger.info("Uploaded %s PDF(s) to OneDrive.", len(uploaded_files))
    return uploaded_files


def log_manual_preparation_instructions(downloaded_paths: Iterable[str]) -> None:
    """Emit clear local-dashboard instructions before pausing."""
    logger = get_run_logger()
    downloaded_count = len(list(downloaded_paths))

    logger.info("Phase 1 complete: downloaded %s PDF(s).", downloaded_count)
    logger.info("The flow will now pause for manual preparation.")
    logger.info("Clean files in %s, then move final PDFs to %s.", UNPREPARED_DIR, PREPARED_DIR)
    logger.info("Resume this flow run from the local Prefect UI at http://127.0.0.1:4200")


@flow(name="local-daily-pdf-onedrive-workflow", log_prints=True)
def daily_pdf_workflow(
    target_url: str | None = None,
    onedrive_folder_path: str | None = None,
    archive_after_upload: bool = True,
) -> list[str]:
    """
    Three-phase local workflow:
      1. Scrape PDFs into ./unprepared_data.
      2. Pause while a human prepares files and moves them to ./prepared_data.
      3. Upload prepared PDFs to OneDrive.
    """
    resolved_target_url = target_url or get_config_value(
        "TARGET_PDF_URL",
        block_name="target-pdf-url",
        required=False,
        default=DEFAULT_TARGET_URL,
    )
    resolved_onedrive_folder = onedrive_folder_path or get_config_value(
        "ONEDRIVE_FOLDER_PATH",
        block_name="onedrive-folder-path",
        required=False,
        default=DEFAULT_ONEDRIVE_FOLDER,
    )

    downloaded_paths = scrape_pdfs(resolved_target_url)
    log_manual_preparation_instructions(downloaded_paths)

    approval = pause_flow_run(
        wait_for_input=ManualPreparationApproval,
        timeout=None,
    )

    if not approval.approved:
        raise RuntimeError(
            "Manual preparation was not approved; stopping before OneDrive upload."
        )

    return upload_prepared_pdfs_to_onedrive(
        resolved_onedrive_folder,
        archive_after_upload=archive_after_upload,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Serve this flow as a local Prefect deployment instead of running once.",
    )
    parser.add_argument(
        "--target-url",
        default=None,
        help="Page to crawl for PDF links. Defaults to TARGET_PDF_URL or a placeholder.",
    )
    parser.add_argument(
        "--onedrive-folder",
        default=None,
        help="OneDrive folder path. Defaults to ONEDRIVE_FOLDER_PATH or PrefectPDFUploads.",
    )
    parser.add_argument(
        "--delete-after-upload",
        action="store_true",
        help="Delete prepared PDFs after upload instead of archiving them locally.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    flow_kwargs = {
        "target_url": args.target_url,
        "onedrive_folder_path": args.onedrive_folder,
        "archive_after_upload": not args.delete_after_upload,
    }

    if args.serve:
        daily_pdf_workflow.serve(
            name="local-daily-pdf-onedrive-deployment",
            cron="0 8 * * *",
            parameters=flow_kwargs,
        )
    else:
        daily_pdf_workflow(**flow_kwargs)
