import asyncio
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable

import aiohttp

log = logging.getLogger(__name__)


@dataclass
class RagFlowSyncConfig:
    enabled: bool
    base_url: str
    api_key: str
    dataset_id: str
    upload_path_template: str
    parse_path_template: str
    status_path_template: str
    auto_parse: bool
    file_field: str
    timeout_seconds: int
    status_poll_interval_seconds: int
    status_poll_timeout_seconds: int


def get_ragflow_sync_config() -> RagFlowSyncConfig:
    base_url = os.getenv('RAGFLOW_BASE_URL', '').rstrip('/')
    return RagFlowSyncConfig(
        enabled=os.getenv('RAGFLOW_SYNC_ON_UPLOAD', 'false').lower() == 'true',
        base_url=base_url,
        api_key=os.getenv('RAGFLOW_API_KEY', ''),
        dataset_id=os.getenv('RAGFLOW_DATASET_ID', ''),
        upload_path_template=os.getenv(
            'RAGFLOW_UPLOAD_PATH_TEMPLATE',
            '/api/v1/datasets/{dataset_id}/documents',
        ),
        parse_path_template=os.getenv(
            'RAGFLOW_PARSE_PATH_TEMPLATE',
            '/api/v1/datasets/{dataset_id}/chunks',
        ),
        status_path_template=os.getenv(
            'RAGFLOW_STATUS_PATH_TEMPLATE',
            '/api/v1/datasets/{dataset_id}/documents',
        ),
        auto_parse=os.getenv('RAGFLOW_AUTO_PARSE', 'true').lower() == 'true',
        file_field=os.getenv('RAGFLOW_FILE_FIELD', 'file'),
        timeout_seconds=int(os.getenv('RAGFLOW_UPLOAD_TIMEOUT_SECONDS', '120')),
        status_poll_interval_seconds=int(os.getenv('RAGFLOW_STATUS_POLL_INTERVAL_SECONDS', '3')),
        status_poll_timeout_seconds=int(os.getenv('RAGFLOW_STATUS_POLL_TIMEOUT_SECONDS', '300')),
    )


def _first_document_id(value: Any) -> str | None:
    if isinstance(value, dict):
        for key in ('document_id', 'doc_id', 'id'):
            found = value.get(key)
            if isinstance(found, str) and found:
                return found
        for nested in value.values():
            found = _first_document_id(nested)
            if found:
                return found
    elif isinstance(value, list):
        for item in value:
            found = _first_document_id(item)
            if found:
                return found
    return None


def _url_from_template(config: RagFlowSyncConfig, template: str) -> str:
    path = template.format(dataset_id=config.dataset_id)
    if path.startswith('http://') or path.startswith('https://'):
        return path
    return f'{config.base_url}{path if path.startswith("/") else "/" + path}'


def _document_status_from_payload(payload: Any, document_id: str) -> dict | None:
    docs = []
    if isinstance(payload, dict):
        data = payload.get('data')
        if isinstance(data, dict):
            docs = data.get('docs') or data.get('documents') or []
        elif isinstance(data, list):
            docs = data
    elif isinstance(payload, list):
        docs = payload

    if not isinstance(docs, list):
        return None

    for doc in docs:
        if not isinstance(doc, dict):
            continue
        if doc.get('id') != document_id and doc.get('document_id') != document_id:
            continue

        run = doc.get('run') or doc.get('status') or doc.get('parse_status')
        progress_msg = doc.get('progress_msg')
        if isinstance(progress_msg, str):
            progress_msg = progress_msg[:1000]

        sync_status = 'processing'
        if run == 'DONE':
            sync_status = 'ready'
        elif run in ('FAIL', 'CANCEL'):
            sync_status = 'failed'

        return {
            'sync_status': sync_status,
            'dataset_id': doc.get('dataset_id'),
            'document_id': document_id,
            'document_name': doc.get('name'),
            'parse_status': run,
            'progress': doc.get('progress'),
            'progress_msg': progress_msg,
            'chunk_count': doc.get('chunk_count'),
            'token_count': doc.get('token_count'),
        }

    return None


async def get_ragflow_document_status(
    *,
    document_id: str,
    config: RagFlowSyncConfig | None = None,
) -> dict:
    config = config or get_ragflow_sync_config()
    if not config.enabled:
        return {'sync_status': 'skipped', 'reason': 'RAGFLOW_SYNC_ON_UPLOAD is not enabled'}
    if not document_id:
        return {'sync_status': 'skipped', 'reason': 'No document_id available'}

    headers = {'Authorization': f'Bearer {config.api_key}'} if config.api_key else {}
    timeout = aiohttp.ClientTimeout(total=config.timeout_seconds)

    async with aiohttp.ClientSession(timeout=timeout, trust_env=True) as session:
        async with session.get(_url_from_template(config, config.status_path_template), headers=headers) as response:
            response_text = await response.text()
            if response.status >= 400:
                return {
                    'sync_status': 'failed',
                    'dataset_id': config.dataset_id,
                    'document_id': document_id,
                    'status_code': response.status,
                    'error': response_text[:2000],
                }

    try:
        payload = json.loads(response_text) if response_text else {}
    except json.JSONDecodeError:
        payload = {'raw_response': response_text}

    status = _document_status_from_payload(payload, document_id)
    if not status:
        return {
            'sync_status': 'processing',
            'dataset_id': config.dataset_id,
            'document_id': document_id,
            'parse_status': 'UNKNOWN',
            'progress_msg': 'Document was uploaded, but its parse status is not visible yet.',
        }

    return {
        'dataset_id': config.dataset_id,
        **status,
    }


async def wait_for_ragflow_document_ready(
    *,
    document_id: str,
    config: RagFlowSyncConfig | None = None,
    on_status: Callable[[dict], Awaitable[None]] | None = None,
) -> dict:
    config = config or get_ragflow_sync_config()
    interval = max(1, config.status_poll_interval_seconds)
    deadline = asyncio.get_running_loop().time() + max(1, config.status_poll_timeout_seconds)
    latest: dict = {
        'sync_status': 'processing',
        'dataset_id': config.dataset_id,
        'document_id': document_id,
        'parse_status': 'PENDING',
    }

    while True:
        latest = await get_ragflow_document_status(document_id=document_id, config=config)
        run = latest.get('parse_status')
        if run == 'DONE':
            latest = {**latest, 'sync_status': 'ready'}
        elif run in ('FAIL', 'CANCEL'):
            latest = {**latest, 'sync_status': 'failed'}

        if on_status:
            await on_status(latest)

        if latest.get('sync_status') in ('ready', 'failed', 'skipped'):
            return latest

        if asyncio.get_running_loop().time() >= deadline:
            return {
                **latest,
                'sync_status': 'processing_timeout',
                'timeout_seconds': config.status_poll_timeout_seconds,
            }

        await asyncio.sleep(interval)


async def _start_document_parse(
    *,
    session: aiohttp.ClientSession,
    config: RagFlowSyncConfig,
    headers: dict,
    document_ids: list[str],
) -> dict:
    if not config.auto_parse:
        return {'parse_status': 'skipped', 'reason': 'RAGFLOW_AUTO_PARSE is not enabled'}
    if not document_ids:
        return {'parse_status': 'skipped', 'reason': 'No document_id returned from RAGFlow upload'}

    async with session.post(
        _url_from_template(config, config.parse_path_template),
        json={'document_ids': document_ids},
        headers=headers,
    ) as response:
        response_text = await response.text()
        if response.status >= 400:
            return {
                'parse_status': 'failed',
                'status_code': response.status,
                'error': response_text[:2000],
            }

    try:
        payload = json.loads(response_text) if response_text else {}
    except json.JSONDecodeError:
        payload = {'raw_response': response_text}

    return {'parse_status': 'started', 'response': payload}


async def upload_document_to_ragflow(
    *,
    file_path: str,
    filename: str,
    content_type: str | None,
    metadata: dict | None = None,
    config: RagFlowSyncConfig | None = None,
) -> dict:
    config = config or get_ragflow_sync_config()
    if not config.enabled:
        return {'sync_status': 'skipped', 'reason': 'RAGFLOW_SYNC_ON_UPLOAD is not enabled'}
    if not config.base_url:
        return {'sync_status': 'skipped', 'reason': 'RAGFLOW_BASE_URL is not configured'}
    if not config.dataset_id:
        return {'sync_status': 'skipped', 'reason': 'RAGFLOW_DATASET_ID is not configured'}
    if not config.api_key:
        return {'sync_status': 'skipped', 'reason': 'RAGFLOW_API_KEY is not configured'}

    resolved_path = Path(file_path)
    if not resolved_path.is_file():
        return {'sync_status': 'failed', 'error': f'File not found: {file_path}'}

    headers = {}
    if config.api_key:
        headers['Authorization'] = f'Bearer {config.api_key}'

    form = aiohttp.FormData()
    form.add_field('metadata', json.dumps(metadata or {}, ensure_ascii=False))
    with resolved_path.open('rb') as file_obj:
        form.add_field(
            config.file_field,
            file_obj,
            filename=filename,
            content_type=content_type or 'application/octet-stream',
        )
        timeout = aiohttp.ClientTimeout(total=config.timeout_seconds)
        async with aiohttp.ClientSession(timeout=timeout, trust_env=True) as session:
            async with session.post(_url_from_template(config, config.upload_path_template), data=form, headers=headers) as response:
                response_text = await response.text()
                if response.status >= 400:
                    return {
                        'sync_status': 'failed',
                        'status_code': response.status,
                        'error': response_text[:2000],
                    }

            try:
                payload = json.loads(response_text) if response_text else {}
            except json.JSONDecodeError:
                payload = {'raw_response': response_text}

            document_id = _first_document_id(payload)
            parse_result = await _start_document_parse(
                session=session,
                config=config,
                headers=headers,
                document_ids=[document_id] if document_id else [],
            )

    return {
        'sync_status': 'completed',
        'dataset_id': config.dataset_id,
        'document_id': document_id,
        **parse_result,
        'response': payload,
    }
