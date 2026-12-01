import { getFileById } from '$lib/apis/files';

const sleep = (ms: number) =>
	new Promise((resolve) => setTimeout(resolve, ms));

const terminalStatuses = new Set([
	'ready',
	'failed',
	'skipped',
	'processing_timeout'
]);

export const isNemoProcessing = (file: any) => {
	const nemo =
		file?.data?.nemo ??
		file?.file?.data?.nemo;

	if (!nemo) {
		return false;
	}

	if (
		nemo?.sync_status === 'ready' &&
		nemo?.index_ready === true
	) {
		return false;
	}

	return !terminalStatuses.has(
		nemo?.sync_status
	);
};

export const waitForNemoUploadReady = async (
	token: string,
	fileId: string,
	onStatus: (
		file: any,
		processing: boolean
	) => void,
	options: {
		intervalMs?: number;
		maxAttempts?: number;
	} = {}
) => {
	const intervalMs =
		options.intervalMs ?? 2500;

	// 2500 ms x 1440 ≈ 1 hour
	const maxAttempts =
		options.maxAttempts ?? 1440;

	let latest: any = null;

	for (
		let attempt = 0;
		attempt < maxAttempts;
		attempt += 1
	) {
		latest = await getFileById(
			token,
			fileId
		);

		const nemo =
			latest?.data?.nemo;

		const processing =
			isNemoProcessing(latest);

		onStatus(
			latest,
			processing
		);

		if (
			nemo &&
			!processing
		) {
			return latest;
		}

		await sleep(intervalMs);
	}

	onStatus(latest, false);

	return latest;
};
