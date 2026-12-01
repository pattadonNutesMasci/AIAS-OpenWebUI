import asyncio

from open_webui.integrations.ragflow_client import (
    RagFlowSyncConfig,
    _document_status_from_payload,
    _first_document_id,
    upload_document_to_ragflow,
)


def test_first_document_id_handles_nested_ragflow_payload():
    payload = {
        'code': 0,
        'data': [
            {
                'name': 'quality-manual.pdf',
                'document_id': 'doc_123',
            }
        ],
    }

    assert _first_document_id(payload) == 'doc_123'


def test_upload_document_to_ragflow_skips_when_disabled(tmp_path):
    file_path = tmp_path / 'sample.txt'
    file_path.write_text('sample')

    result = asyncio.run(
        upload_document_to_ragflow(
            file_path=str(file_path),
            filename='sample.txt',
            content_type='text/plain',
            config=RagFlowSyncConfig(
                enabled=False,
                base_url='http://ragflow.local',
                api_key='',
                dataset_id='dataset_1',
                upload_path_template='/api/v1/datasets/{dataset_id}/documents',
                parse_path_template='/api/v1/datasets/{dataset_id}/chunks',
                status_path_template='/api/v1/datasets/{dataset_id}/documents',
                auto_parse=True,
                file_field='file',
                timeout_seconds=1,
                status_poll_interval_seconds=1,
                status_poll_timeout_seconds=1,
            ),
        )
    )

    assert result == {
        'sync_status': 'skipped',
        'reason': 'RAGFLOW_SYNC_ON_UPLOAD is not enabled',
    }


def test_document_status_from_payload_extracts_ragflow_progress():
    payload = {
        'code': 0,
        'data': {
            'docs': [
                {
                    'id': 'doc_1',
                    'name': 'quality-manual.pdf',
                    'run': 'RUNNING',
                    'progress': 0.42,
                    'chunk_count': 22,
                    'token_count': 2944,
                    'progress_msg': 'OCR is processing pages',
                }
            ]
        },
    }

    assert _document_status_from_payload(payload, 'doc_1') == {
        'sync_status': 'processing',
        'dataset_id': None,
        'document_id': 'doc_1',
        'document_name': 'quality-manual.pdf',
        'parse_status': 'RUNNING',
        'progress': 0.42,
        'progress_msg': 'OCR is processing pages',
        'chunk_count': 22,
        'token_count': 2944,
    }


def test_document_status_from_payload_marks_done_ready():
    payload = {
        'data': {
            'docs': [
                {
                    'id': 'doc_1',
                    'run': 'DONE',
                    'progress': 1.0,
                }
            ]
        },
    }

    status = _document_status_from_payload(payload, 'doc_1')

    assert status['sync_status'] == 'ready'
    assert status['parse_status'] == 'DONE'
