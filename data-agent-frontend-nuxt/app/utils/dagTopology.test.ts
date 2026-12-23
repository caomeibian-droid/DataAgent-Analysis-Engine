import { describe, expect, it } from 'vitest';
import { applyDagEvent } from './dagTopology';
import type { DagExecutionEvent } from '~/services/graph';

const plan = (runId = 'run-1', version = 1): DagExecutionEvent => ({
	runId, executionVersion: version, eventSeq: 1, type: 'PLAN_CREATED', status: 'PENDING',
	plan: [
		{ id: 'current', type: 'DAG_SQL_QUERY', dependencies: [] },
		{ id: 'previous', type: 'DAG_SQL_QUERY', dependencies: [] },
		{ id: 'growth', type: 'DAG_YOY', dependencies: ['current', 'previous'] },
		{ id: 'ranking', type: 'DAG_RANK', dependencies: ['current'] },
		{ id: 'report', type: 'DAG_COMBINE', dependencies: ['growth', 'ranking'] },
	],
});
const event = (seq: number, nodeId: string, status: string, version = 1): DagExecutionEvent => ({
	runId: 'run-1', executionVersion: version, eventSeq: seq, type: `NODE_${status}`,
	nodeId, status,
});

describe('DAG SSE state reducer', () => {
	it('builds parallel branches and shared dependencies from the real plan shape', () => {
		let run = applyDagEvent(null, plan())!;
		expect(run.nodes.growth?.dependencies).toEqual(['current', 'previous']);
		expect(run.nodes.ranking?.dependencies).toEqual(['current']);
		run = applyDagEvent(run, event(2, 'current', 'RUNNING'))!;
		run = applyDagEvent(run, event(3, 'previous', 'RUNNING'))!;
		expect(run.nodes.current?.status).toBe('RUNNING');
		expect(run.nodes.previous?.status).toBe('RUNNING');
	});
	it('shows repair, success, skipped descendants and final failure', () => {
		let run = applyDagEvent(null, plan())!;
		run = applyDagEvent(run, { ...event(2, 'current', 'REPAIRING'), repairCount: 1, errorCategory: 'COLUMN_MISSING' })!;
		expect(run.nodes.current?.repairCount).toBe(1);
		run = applyDagEvent(run, event(3, 'current', 'FAILED'))!;
		run = applyDagEvent(run, event(4, 'growth', 'SKIPPED'))!;
		run = applyDagEvent(run, { ...event(5, '', 'FAILED'), type: 'RUN_FAILED' })!;
		expect(run.nodes.growth?.status).toBe('SKIPPED');
		expect(run.status).toBe('FAILED');
	});
	it('ignores duplicates, old versions and late RUNNING after terminal state', () => {
		let run = applyDagEvent(null, plan())!;
		run = applyDagEvent(run, event(2, 'current', 'SUCCEEDED'))!;
		expect(applyDagEvent(run, event(2, 'current', 'FAILED'))).toBe(run);
		run = applyDagEvent(run, event(3, 'current', 'RUNNING'))!;
		expect(run.nodes.current?.status).toBe('SUCCEEDED');
		expect(applyDagEvent(run, event(4, 'current', 'FAILED', 0))).toBe(run);
	});
	it('marks event gaps and resets only for a new execution version', () => {
		let run = applyDagEvent(null, plan())!;
		run = applyDagEvent(run, event(4, 'previous', 'RUNNING'))!;
		expect(run.gap).toBe(true);
		const resumed = applyDagEvent(run, plan('run-1', 2))!;
		expect(resumed.gap).toBe(false);
		expect(resumed.executionVersion).toBe(2);
		expect(applyDagEvent(resumed, plan('run-1', 1))).toBe(resumed);
		expect(applyDagEvent(resumed, plan('different-run', 1))).not.toBeNull();
	});
});
