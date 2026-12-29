import json
from pathlib import Path

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

import config

SCOPES = ["https://www.googleapis.com/auth/drive"]


def _service():
    configured_path = config.GDRIVE_CREDENTIALS_FILE
    if not configured_path:
        raise RuntimeError("GDRIVE_CREDENTIALS_FILE not set or missing")
    creds_path = Path(configured_path)
    if not creds_path.exists():
        raise RuntimeError("GDRIVE_CREDENTIALS_FILE not set or missing")
    try:
        with creds_path.open(encoding="utf-8") as credentials_file:
            info = json.load(credentials_file)
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(
            f"Cannot read Google credentials JSON at {creds_path}: {exc}"
        ) from exc

    if isinstance(info, dict) and ("installed" in info or "web" in info):
        raise RuntimeError(
            f"{creds_path} is an OAuth client secrets file; this uploader requires "
            "a service-account key JSON. Create/download a service-account key "
            "and share the target Drive folder with its client_email."
        )
    required_fields = {"type", "client_email", "token_uri", "private_key"}
    if not isinstance(info, dict) or not required_fields.issubset(info):
        if isinstance(info, dict):
            missing = sorted(required_fields - set(info))
        else:
            missing = sorted(required_fields)
        raise RuntimeError(
            f"{creds_path} is not a service-account key JSON; missing required "
            f"fields: {', '.join(missing)}. Download a service-account key and "
            "share the target Drive folder with its client_email."
        )
    if info.get("type") != "service_account":
        raise RuntimeError(
            f"{creds_path} is not marked as a service-account key; "
            "set GDRIVE_CREDENTIALS_FILE to a service-account JSON key."
        )

    creds = service_account.Credentials.from_service_account_file(
        creds_path, scopes=SCOPES
    )
    return build("drive", "v3", credentials=creds, cache_discovery=False)


def _find_or_create_folder(service, folder_id):
    if not folder_id:
        raise RuntimeError("GDRIVE_FOLDER_ID not set")
    try:
        file = (
            service.files()
            .get(
                fileId=folder_id,
                fields="id,name,mimeType",
                supportsAllDrives=True,
            )
            .execute()
        )
        if file.get("mimeType") != "application/vnd.google-apps.folder":
            raise RuntimeError(f"{folder_id} is not a Google Drive folder")
        return file["id"]
    except Exception as exc:
        if getattr(exc, "resp", None) is not None and exc.resp.status == 404:
            raise RuntimeError(
                "Google Drive cannot find or expose the configured folder. Check "
                "that GDRIVE_FOLDER_ID is the folder ID from its URL and share the "
                "folder with the service account's client_email as an Editor. "
                f"Drive returned 404 for folder ID {folder_id}."
            ) from exc
        raise RuntimeError(f"Cannot access Drive folder {folder_id}: {exc}") from exc


def _list_existing(service, folder_id, name):
    q = (
        f"'{folder_id}' in parents and name = '{name}' "
        "and trashed = false"
    )
    res = (
        service.files()
        .list(
            q=q,
            fields="files(id,name)",
            includeItemsFromAllDrives=True,
            supportsAllDrives=True,
        )
        .execute()
    )
    return res.get("files", [])


def upload_file(local_path, folder_id):
    service = _service()
    target_folder = _find_or_create_folder(service, folder_id)
    name = local_path.name
    existing = _list_existing(service, target_folder, name)

    media = MediaFileUpload(str(local_path), resumable=True)
    try:
        if existing:
            file_id = existing[0]["id"]
            service.files().update(
                fileId=file_id,
                media_body=media,
                supportsAllDrives=True,
            ).execute()
            return file_id, "updated"

        file = (
            service.files()
            .create(
                body={"name": name, "parents": [target_folder]},
                media_body=media,
                fields="id",
                supportsAllDrives=True,
            )
            .execute()
        )
        return file.get("id"), "created"
    except Exception as exc:
        response = getattr(exc, "resp", None)
        content = getattr(exc, "content", b"")
        if response is not None and response.status == 403 and b"storageQuotaExceeded" in content:
            raise RuntimeError(
                "Google Drive rejected this upload because service accounts have "
                "no personal storage quota. Upload to a Shared Drive that includes "
                "the service account, or switch to OAuth user credentials for an "
                "account with Drive storage. A My Drive folder shared with a "
                "service account is not sufficient."
            ) from exc
        raise


def upload_day(trading_date, folder_id=None):
    date_dir = config.DATA_DIR / trading_date.isoformat()
    if not date_dir.exists():
        return []

    folder_id = folder_id or config.GDRIVE_FOLDER_ID
    if not folder_id:
        raise RuntimeError("GDRIVE_FOLDER_ID not set")

    uploaded = []
    for path in sorted(date_dir.iterdir()):
        if path.is_file() and path.suffix in (".csv", ".parquet", ".duckdb"):
            file_id, status = upload_file(path, folder_id)
            uploaded.append((path.name, file_id, status))
    return uploaded
