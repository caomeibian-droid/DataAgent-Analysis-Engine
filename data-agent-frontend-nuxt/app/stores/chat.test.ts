import { beforeEach, afterEach, describe, it, expect, vi } from 'vitest';
import { createPinia, setActivePinia } from 'pinia';
import { ref } from 'vue';
import { useChatStore } from './chat';
import { GraphEventType, TextType } from '../services/graph/index';
const fixture = vi.hoisted(() => ({
	callbacks: [] as any[],
	records: [] as any[],
	close: vi.fn(),
	save: vi.fn(),
	history: vi.fn(),
}));
vi.mock('~/services/chat/index', () => ({
	default: {
		saveMessage: (...args: any[]) => fixture.save(...args),
		getSessionMessages: (...args: any[]) => fixture.history(...args),
	},
}));
vi.mock('~/services/graph/index', async (importOriginal) => ({
	...(await importOriginal<any>()),
	default: {
		streamSearch: vi.fn(async (_request: any, ...callbacks: any[]) => {
			fixture.callbacks = callbacks;
			return fixture.close;
		}),
	},
}));
vi.mock('~/services/agentDatasource/index', () => ({ default: {} }));
vi.mock('~/services/datasource/index', () => ({ default: {} }));
vi.mock('~/services/modelConfig/index', () => ({ default: {} }));
const session = {
	id: 'test-session',
	agentId: 1,
	title: 'Existing',
	status: 'active',
	isPinned: false,
};
function output(text: string, textType = TextType.TEXT) {
	return {
		agentId: '1',
		threadId: 'run-1',
		nodeName: 'SqlExecuteNode',
		stepId: 'sql-1',
		attempt: 1,
		eventType: GraphEventType.NODE_OUTPUT,
		textType,
		text,
		error: false,
		complete: false,
	};
}
async function begin() {
	const store = useChatStore();
	store.currentAgentId = 1;
	await store.selectSession(session);
	await store.sendMessage('订单表共有多少条记录？');
	return store;
}
describe('real Pinia chat store with controlled transport and persistence boundaries', () => {
	beforeEach(() => {
		setActivePinia(createPinia());
		vi.clearAllMocks();
		fixture.records = [];
		fixture.callbacks = [];
		vi.stubGlobal('ref', ref);
		vi.stubGlobal('requestAnimationFrame', (callback: any) =>
			setTimeout(callback, 0),
		);
		vi.stubGlobal('cancelAnimationFrame', (id: any) => clearTimeout(id));
		fixture.close.mockResolvedValue(undefined);
		fixture.save.mockImplementation(async (_id: string, message: any) => {
			const saved = { ...message, id: fixture.records.length + 1 };
			fixture.records.push(saved);
			return saved;
		});
		fixture.history.mockImplementation(async () => [...fixture.records]);
	});
	afterEach(() => vi.unstubAllGlobals());
	it('normal result is grouped once, persisted once and restored in a new store', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('开始执行'));
		await fixture.callbacks[0](
			output('{"resultSet":{"data":[{"total":"2"}]}}', TextType.RESULT_SET),
		);
		expect(store.isStreaming).toBe(true);
		await fixture.callbacks[2]();
		expect(store.isStreaming).toBe(false);
		const timelines = fixture.records.filter(
			(m) => m.messageType === 'timeline',
		);
		expect(timelines).toHaveLength(1);
		expect(JSON.parse(timelines[0].content)[0]).toHaveLength(2);
		setActivePinia(createPinia());
		const restored = useChatStore();
		await restored.selectSession(session);
		expect(
			restored.currentMessages.filter((m) => m.messageType === 'timeline'),
		).toHaveLength(1);
	});
	it('security refusal stays ordinary timeline text with no duplicate or blank message', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('SQL 安全校验拒绝：Table access denied'));
		await fixture.callbacks[2]();
		expect(store.isStreaming).toBe(false);
		expect(
			fixture.records.filter((m) => m.messageType === 'timeline'),
		).toHaveLength(1);
		expect(fixture.records.some((m) => m.messageType === 'error')).toBe(false);
		expect(fixture.records.every((m) => m.content.trim().length > 0)).toBe(
			true,
		);
		expect(
			store.currentMessages.some((m) =>
				m.content.includes('Table access denied'),
			),
		).toBe(true);
	});
	it('stops loading before a timeline save that never returns', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('SQL 安全校验拒绝：denied'));
		fixture.save.mockImplementation(() => new Promise(() => {}));
		void fixture.callbacks[2]();
		await Promise.resolve();
		expect(store.isStreaming).toBe(false);
	});
	it('handles duplicate complete and subsequent error only once', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('SQL 安全校验拒绝：denied'));
		await fixture.callbacks[2]();
		await fixture.callbacks[2]();
		await fixture.callbacks[1](new Error('late error'));
		expect(
			fixture.records.filter((m) => m.messageType === 'timeline'),
		).toHaveLength(1);
		expect(fixture.records.some((m) => m.messageType === 'error')).toBe(false);
		expect(store.isStreaming).toBe(false);
	});
	it('keeps local refusal visible if persistence fails', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('SQL 安全校验拒绝：denied'));
		fixture.save.mockRejectedValue(new Error('save failed'));
		await fixture.callbacks[2]();
		expect(store.isStreaming).toBe(false);
		expect(
			store.currentMessages.some((m) => m.content.includes('SQL 安全校验拒绝')),
		).toBe(true);
	});
	it('network error stops loading even while error persistence is pending', async () => {
		const store = await begin();
		await fixture.callbacks[0](output('partial'));
		fixture.save.mockImplementation(() => new Promise(() => {}));
		void fixture.callbacks[1](new Error('network disconnected'));
		await Promise.resolve();
		expect(store.isStreaming).toBe(false);
	});
	it('keeps DAG events isolated to the owning session and outside chat messages', async () => {
		const store = await begin();
		const dag = (eventSeq: number, type: string, nodeId?: string, status = 'RUNNING') => ({
			...output(''), eventType: GraphEventType.DAG_EXECUTION,
			dagEvent: { runId: 'run-1', executionVersion: 1, eventSeq, type, nodeId, status,
				plan: type === 'PLAN_CREATED' ? [{ id: 'query', type: 'DAG_SQL_QUERY', dependencies: [] }] : [] },
		});
		await fixture.callbacks[0](dag(1, 'PLAN_CREATED'));
		await fixture.callbacks[0](dag(2, 'NODE_RUNNING', 'query'));
		expect(store.dagRun?.nodes.query?.status).toBe('RUNNING');
		await store.selectSession({ ...session, id: 'other-session' });
		expect(store.dagRun).toBeNull();
		await fixture.callbacks[0](dag(3, 'NODE_SUCCEEDED', 'query', 'SUCCEEDED'));
		await store.selectSession(session);
		expect(store.dagRun?.nodes.query?.status).toBe('SUCCEEDED');
		await fixture.callbacks[2]();
		expect(store.isStreaming).toBe(false);
		expect(fixture.records.filter(m => m.messageType === 'timeline')).toHaveLength(0);
		expect(fixture.records.filter(m => m.messageType === 'dag-topology')).toHaveLength(1);
		setActivePinia(createPinia());
		const restored = useChatStore();
		await restored.selectSession(session);
		expect(restored.currentMessages.some(m => m.messageType === 'dag-topology')).toBe(true);
	});
	it('marks a disconnected DAG interrupted and saves its last safe state', async () => {
		const store = await begin();
		await fixture.callbacks[0]({ ...output(''), eventType: GraphEventType.DAG_EXECUTION,
			dagEvent: { runId: 'run-1', executionVersion: 1, eventSeq: 1, type: 'PLAN_CREATED',
				status: 'PENDING', plan: [{ id: 'query', type: 'DAG_SQL_QUERY', dependencies: [] }] } });
		await fixture.callbacks[1](new Error('connection lost'));
		expect(store.isStreaming).toBe(false);
		const saved = fixture.records.find(m => m.messageType === 'dag-topology');
		expect(JSON.parse(saved.content).status).toBe('INTERRUPTED');
		expect(JSON.parse(saved.content).gap).toBe(true);
	});
});
