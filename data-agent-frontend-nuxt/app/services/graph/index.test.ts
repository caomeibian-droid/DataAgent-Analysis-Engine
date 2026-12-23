import { beforeEach, afterEach, it, expect, vi } from 'vitest';
import service from './index';
class ControlledEventSource {
	static CLOSED = 2;
	static last: ControlledEventSource;
	readyState = 1;
	close = vi.fn(() => {
		this.readyState = 2;
	});
	onmessage: any;
	onerror: any;
	listeners = new Map<string, any>();
	constructor(public url: string) {
		ControlledEventSource.last = this;
	}
	addEventListener(type: string, callback: any) {
		this.listeners.set(type, callback);
	}
	async emit(type: string, data = '') {
		const event = new MessageEvent(type, { data });
		if (type === 'message') await this.onmessage?.(event);
		else await this.listeners.get(type)?.(event);
	}
}
const request = {
	agentId: '1',
	conversationId: 'test',
	query: 'test',
	humanFeedback: false,
	rejectedPlan: false,
	nl2sqlOnly: true,
};
beforeEach(() => vi.stubGlobal('EventSource', ControlledEventSource));
afterEach(() => vi.unstubAllGlobals());
it('complete closes once and ignores repeated complete, late chunks and network error', async () => {
	const message = vi.fn(),
		error = vi.fn(),
		complete = vi.fn();
	await service.streamSearch(request, message, error, complete);
	const es = ControlledEventSource.last;
	await es.emit('complete');
	await es.emit('complete');
	await es.emit('message', '{}');
	await es.onerror(new Event('error'));
	expect(complete).toHaveBeenCalledTimes(1);
	expect(error).not.toHaveBeenCalled();
	expect(message).not.toHaveBeenCalled();
	expect(es.close).toHaveBeenCalledTimes(1);
});
it('network failure closes before an indefinitely pending error callback', async () => {
	const error = vi.fn(() => new Promise<void>(() => {}));
	const complete = vi.fn();
	await service.streamSearch(request, vi.fn(), error, complete);
	const es = ControlledEventSource.last;
	void es.onerror(new Event('error'));
	await Promise.resolve();
	expect(es.close).toHaveBeenCalledTimes(1);
	expect(error).toHaveBeenCalledTimes(1);
	await es.emit('complete');
	expect(complete).not.toHaveBeenCalled();
});
it('server error uses the reason once even if the callback rejects', async () => {
	const error = vi.fn().mockRejectedValue(new Error('callback failed'));
	await service.streamSearch(request, vi.fn(), error, vi.fn());
	const es = ControlledEventSource.last;
	await expect(
		es.emit('error', JSON.stringify({ text: 'server reason' })),
	).rejects.toThrow('callback failed');
	expect(error).toHaveBeenCalledTimes(1);
	expect(error.mock.calls[0]?.[0].message).toBe('server reason');
	await es.onerror(new Event('error'));
	expect(error).toHaveBeenCalledTimes(1);
});
it('malformed JSON terminates once rather than leaving a reconnecting transport', async () => {
	const error = vi.fn();
	await service.streamSearch(request, vi.fn(), error, vi.fn());
	const es = ControlledEventSource.last;
	await es.emit('message', '{broken');
	await es.emit('message', '{broken');
	expect(error).toHaveBeenCalledTimes(1);
	expect(es.close).toHaveBeenCalledTimes(1);
});
