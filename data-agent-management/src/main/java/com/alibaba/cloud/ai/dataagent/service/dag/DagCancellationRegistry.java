package com.alibaba.cloud.ai.dataagent.service.dag;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;

/** Process-local cancellation signal; the journal remains the authority for terminal state. */
@Component
public final class DagCancellationRegistry {

	private record Running(AtomicBoolean signal, DagRunStore store, DagRunStore.Scope scope) { }

	private final ConcurrentHashMap<String, Running> active = new ConcurrentHashMap<>();

	public AtomicBoolean register(String runId, DagRunStore store, DagRunStore.Scope scope) {
		AtomicBoolean signal = new AtomicBoolean();
		if (active.putIfAbsent(runId, new Running(signal, store, scope)) != null) {
			throw new IllegalStateException("DAG run already active");
		}
		return signal;
	}

	/** A network disconnect interrupts work but never records user cancellation. */
	public void disconnect(String runId) {
		Running running = active.get(runId);
		if (running == null) return;
		running.signal().set(true);
		if (running.store() != null) running.store().interrupt(runId, running.scope());
	}

	/** Only a caller with a server-verified scope may request durable cancellation. */
	public boolean cancel(String runId, DagRunStore.Scope verifiedScope) {
		Running running = active.get(runId);
		DagRunStore store = running == null ? null : running.store();
		if (store == null) return false;
		boolean won = store.cancel(runId, verifiedScope);
		if (won) running.signal().set(true);
		return won;
	}

	public void unregister(String runId, AtomicBoolean signal) {
		active.computeIfPresent(runId, (ignored, current) -> current.signal() == signal ? null : current);
	}
}
