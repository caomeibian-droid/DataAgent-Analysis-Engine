import type { DagExecutionEvent } from '~/services/graph';

export interface DagNodeView {
	id: string;
	type: string;
	dependencies: string[];
	status: string;
	startedAt?: string;
	finishedAt?: string;
	durationMillis?: number;
	repairCount: number;
	errorCategory?: string;
	resultSummary?: string;
	lastSeq: number;
}

export interface DagRunView {
	runId: string;
	executionVersion: number;
	lastSeq: number;
	status: string;
	gap: boolean;
	nodes: Record<string, DagNodeView>;
	order: string[];
}

const terminal = new Set(['SUCCEEDED', 'FAILED', 'SKIPPED', 'CANCELLED']);

export function applyDagEvent(current: DagRunView | null, event: DagExecutionEvent): DagRunView | null {
	if (!event.runId || !Number.isSafeInteger(event.eventSeq) || event.eventSeq < 1) return current;
	if (event.type === 'PLAN_CREATED') {
		if (current?.runId === event.runId && event.executionVersion < current.executionVersion) return current;
		if (current?.runId === event.runId && event.executionVersion === current.executionVersion
			&& event.eventSeq <= current.lastSeq) return current;
		const nodes: Record<string, DagNodeView> = {};
		const order: string[] = [];
		for (const item of event.plan || []) {
			if (!item.id || nodes[item.id]) continue;
			nodes[item.id] = { id: item.id, type: item.type, dependencies: item.dependencies || [],
				status: 'PENDING', repairCount: 0, lastSeq: event.eventSeq };
			order.push(item.id);
		}
		return { runId: event.runId, executionVersion: event.executionVersion, lastSeq: event.eventSeq,
			status: 'RUNNING', gap: false, nodes, order };
	}
	if (!current || event.runId !== current.runId || event.executionVersion !== current.executionVersion
		|| event.eventSeq <= current.lastSeq) return current;
	const gap = current.gap || event.eventSeq !== current.lastSeq + 1;
	if (event.type.startsWith('RUN_')) {
		return { ...current, lastSeq: event.eventSeq, gap, status: event.status };
	}
	if (!event.nodeId) return { ...current, lastSeq: event.eventSeq, gap };
	const previous = current.nodes[event.nodeId];
	if (!previous) return { ...current, lastSeq: event.eventSeq, gap: true };
	if (terminal.has(previous.status) && !terminal.has(event.status)) {
		return { ...current, lastSeq: event.eventSeq, gap };
	}
	const node: DagNodeView = {
		...previous, status: event.status, lastSeq: event.eventSeq,
		startedAt: event.startedAt || previous.startedAt,
		finishedAt: event.finishedAt || previous.finishedAt,
		durationMillis: event.durationMillis ?? previous.durationMillis,
		repairCount: event.repairCount ?? previous.repairCount,
		errorCategory: event.errorCategory || previous.errorCategory,
		resultSummary: event.resultSummary || previous.resultSummary,
	};
	return { ...current, lastSeq: event.eventSeq, gap, nodes: { ...current.nodes, [node.id]: node } };
}
