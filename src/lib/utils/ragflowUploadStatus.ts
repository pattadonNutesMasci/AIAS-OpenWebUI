import { getFileById } from '$lib/apis/files';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const terminalSyncStatuses = new Set(['ready', 'failed', 'skipped', 'processing_timeout']);

export const isRagFlowProcessing = (file: any) => {
	const ragflow = file?.data?.ragflow ?? file?.file?.data?.ragflow;
	if (!ragflow) {
		return false;
	}

	if (ragflow?.parse_status === 'DONE') {
		return false;
	}

	return !terminalSyncStatuses.has(ragflow?.sync_status);
};

export const waitForRagFlowUploadReady = async (
	token: string,
	fileId: string,
	onStatus: (file: any, processing: boolean) => void,
	options: {
		intervalMs?: number;
		maxAttempts?: number;
		noMetadataAttempts?: number;
	} = {}
) => {
	const intervalMs = options.intervalMs ?? 2500;
	const maxAttempts = options.maxAttempts ?? 140;
	const noMetadataAttempts = options.noMetadataAttempts ?? 6;

	let latest = null;
	let missingMetadataCount = 0;

	for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
		latest = await getFileById(token, fileId);
		const ragflow = latest?.data?.ragflow;

		if (!ragflow) {
			missingMetadataCount += 1;
			if (missingMetadataCount >= noMetadataAttempts) {
				onStatus(latest, false);
				return latest;
			}
			onStatus(latest, true);
			await sleep(intervalMs);
			continue;
		}

		const processing = isRagFlowProcessing(latest);
		onStatus(latest, processing);
		if (!processing) {
			return latest;
		}

		await sleep(intervalMs);
	}

	onStatus(latest, false);
	return latest;
};
