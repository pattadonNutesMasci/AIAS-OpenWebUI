import asyncio
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable

import aiohttp


@dataclass
class NemoSyncConfig:
    enabled: bool
    base_url: str
    timeout_seconds: int
    poll_interval_seconds: int
    poll_timeout_seconds: int


def get_nemo_sync_config() -> NemoSyncConfig:
    return NemoSyncConfig(
        enabled=(
            os.getenv(
                "NEMO_SYNC_ON_UPLOAD",
                "false",
            ).lower()
            == "true"
        ),
        base_url=os.getenv(
            "NEMO_BASE_URL",
            "",
        ).rstrip("/"),
        timeout_seconds=int(
            os.getenv(
                "NEMO_UPLOAD_TIMEOUT_SECONDS",
                "120",
            )
        ),
        poll_interval_seconds=int(
            os.getenv(
                "NEMO_STATUS_POLL_INTERVAL_SECONDS",
                "3",
            )
        ),
        poll_timeout_seconds=int(
            os.getenv(
                "NEMO_STATUS_POLL_TIMEOUT_SECONDS",
                "3600",
            )
        ),
    )


def _normalize_status(
    payload: dict,
    *,
    collection_id: str,
    document_id: str,
) -> dict:
    processing = (
        payload.get("processing")
        or {}
    )

    status = payload.get("status")
    stage = payload.get("stage")

    index_ready = (
        processing.get("index_ready")
        is True
    )

    if (
        status == "ready"
        and index_ready
    ):
        sync_status = "ready"
    elif status == "failed":
        sync_status = "failed"
    else:
        sync_status = "processing"

    return {
        "sync_status": sync_status,
        "collection_id": collection_id,
        "document_id": document_id,
        "status": status,
        "stage": stage,
        "pages": processing.get("pages"),
        "chunks": processing.get("chunks"),
        "index_ready": index_ready,
        "error": payload.get("error"),
    }


async def upload_document_to_nemo(
    *,
    file_path: str,
    filename: str,
    content_type: str | None,
    collection_id: str,
    config: NemoSyncConfig | None = None,
) -> dict:
    config = (
        config
        or get_nemo_sync_config()
    )

    if not config.enabled:
        return {
            "sync_status": "skipped",
            "reason":
                "NEMO_SYNC_ON_UPLOAD disabled",
        }

    if not config.base_url:
        return {
            "sync_status": "failed",
            "error":
                "NEMO_BASE_URL not configured",
        }

    path = Path(file_path)

    if not path.is_file():
        return {
            "sync_status": "failed",
            "error":
                f"File not found: {file_path}",
        }

    form = aiohttp.FormData()

    form.add_field(
        "collection_id",
        collection_id,
    )

    with path.open("rb") as f:
        form.add_field(
            "file",
            f,
            filename=filename,
            content_type=(
                content_type
                or "application/pdf"
            ),
        )

        timeout = aiohttp.ClientTimeout(
            total=config.timeout_seconds
        )

        async with aiohttp.ClientSession(
            timeout=timeout,
            trust_env=False,
        ) as session:
            async with session.post(
                f"{config.base_url}"
                "/api/v1/documents",
                data=form,
            ) as response:
                text = await response.text()

                if response.status >= 400:
                    return {
                        "sync_status": "failed",
                        "collection_id":
                            collection_id,
                        "status_code":
                            response.status,
                        "error":
                            text[:2000],
                    }

    try:
        payload = (
            json.loads(text)
            if text
            else {}
        )
    except json.JSONDecodeError:
        return {
            "sync_status": "failed",
            "collection_id":
                collection_id,
            "error":
                "Invalid JSON from NeMo",
        }

    document_id = payload.get(
        "document_id"
    )

    if not document_id:
        return {
            "sync_status": "failed",
            "collection_id":
                collection_id,
            "error":
                "NeMo response has no document_id",
        }

    return _normalize_status(
        payload,
        collection_id=collection_id,
        document_id=document_id,
    )


async def get_nemo_document_status(
    *,
    collection_id: str,
    document_id: str,
    config: NemoSyncConfig | None = None,
) -> dict:
    config = (
        config
        or get_nemo_sync_config()
    )

    url = (
        f"{config.base_url}"
        f"/api/v1/documents/"
        f"{collection_id}/"
        f"{document_id}"
    )

    timeout = aiohttp.ClientTimeout(
        total=config.timeout_seconds
    )

    async with aiohttp.ClientSession(
        timeout=timeout,
        trust_env=False,
    ) as session:
        async with session.get(
            url
        ) as response:
            text = await response.text()

            if response.status >= 400:
                return {
                    "sync_status": "failed",
                    "collection_id":
                        collection_id,
                    "document_id":
                        document_id,
                    "status_code":
                        response.status,
                    "error":
                        text[:2000],
                }

    try:
        payload = (
            json.loads(text)
            if text
            else {}
        )
    except json.JSONDecodeError:
        return {
            "sync_status": "failed",
            "collection_id":
                collection_id,
            "document_id":
                document_id,
            "error":
                "Invalid JSON status from NeMo",
        }

    return _normalize_status(
        payload,
        collection_id=collection_id,
        document_id=document_id,
    )


async def wait_for_nemo_document_ready(
    *,
    collection_id: str,
    document_id: str,
    config: NemoSyncConfig | None = None,
    on_status:
        Callable[[dict], Awaitable[None]]
        | None = None,
) -> dict:
    config = (
        config
        or get_nemo_sync_config()
    )

    deadline = (
        asyncio.get_running_loop().time()
        + config.poll_timeout_seconds
    )

    while True:
        latest = (
            await get_nemo_document_status(
                collection_id=collection_id,
                document_id=document_id,
                config=config,
            )
        )

        if on_status:
            await on_status(latest)

        if latest.get(
            "sync_status"
        ) in {
            "ready",
            "failed",
            "skipped",
        }:
            return latest

        if (
            asyncio.get_running_loop().time()
            >= deadline
        ):
            latest = {
                **latest,
                "sync_status":
                    "processing_timeout",
            }

            if on_status:
                await on_status(latest)

            return latest

        await asyncio.sleep(
            max(
                1,
                config.poll_interval_seconds,
            )
        )
