<template>
	<section class="dag-panel">
		<header class="dag-header">
			<div>
				<strong>分析过程</strong>
				<span class="run-status">{{ statusLabel(run.status) }} · {{ run.order.length }} 个任务</span>
			</div>
			<div class="dag-actions">
				<button type="button" @click="expanded = !expanded">{{ expanded ? '收起' : '展开' }}</button>
			</div>
		</header>
		<div v-if="expanded" class="dag-content">
			<p v-if="run.gap" class="gap-note">事件有缺口，当前状态可能不完整；请以最终回答为准。</p>
			<div class="canvas-toolbar">
				<button type="button" aria-label="放大" @click="zoom(1.2)">＋</button>
				<button type="button" aria-label="缩小" @click="zoom(1 / 1.2)">－</button>
				<button type="button" @click="fit">适应画布</button>
			</div>
			<div ref="viewport" class="dag-viewport" @wheel.prevent="onWheel"
				@pointerdown="onPointerDown" @pointermove="onPointerMove" @pointerup="onPointerUp" @pointercancel="onPointerUp">
				<div class="dag-stage" :style="stageStyle">
					<svg class="dag-edges" :width="layout.width" :height="layout.height" aria-hidden="true">
						<path v-for="edge in layout.edges" :key="edge.key" :d="edge.path" />
					</svg>
					<button v-for="item in layout.nodes" :key="item.id" type="button" class="dag-node"
						:class="statusClass(run.nodes[item.id]?.status)" :style="{ left: `${item.x}px`, top: `${item.y}px` }"
						@click="selectedId = item.id">
						<span class="node-status"><span class="status-dot" />{{ statusLabel(run.nodes[item.id]?.status) }}</span>
						<strong>{{ item.id }}</strong>
						<small>{{ typeLabel(run.nodes[item.id]?.type) }}</small>
						<span v-if="run.nodes[item.id]?.durationMillis != null" class="node-time">
							{{ run.nodes[item.id]?.durationMillis }} ms
						</span>
					</button>
				</div>
			</div>
			<aside v-if="selected" class="dag-details">
				<div><strong>{{ selected.id }}</strong><button type="button" aria-label="关闭详情" @click="selectedId = null">×</button></div>
				<dl>
					<dt>任务类型</dt><dd>{{ typeLabel(selected.type) }}</dd>
					<dt>依赖任务</dt><dd>{{ selected.dependencies.join('、') || '无' }}</dd>
					<dt>状态</dt><dd>{{ statusLabel(selected.status) }}</dd>
					<dt>执行耗时</dt><dd>{{ selected.durationMillis == null ? '—' : `${selected.durationMillis} ms` }}</dd>
					<dt>SQL 修复</dt><dd>{{ selected.repairCount }} 次</dd>
					<dt>错误类别</dt><dd>{{ selected.errorCategory || '—' }}</dd>
					<dt>结果摘要</dt><dd>{{ selected.resultSummary || '—' }}</dd>
				</dl>
			</aside>
		</div>
	</section>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue';
import type { DagRunView } from '~/utils/dagTopology';

const props = defineProps<{ run: DagRunView }>();
const expanded = ref(true);
const selectedId = ref<string | null>(null);
const selected = computed(() => selectedId.value ? props.run.nodes[selectedId.value] : null);
const viewport = ref<HTMLElement | null>(null);
const scale = ref(1);
const offsetX = ref(12);
const offsetY = ref(12);
const stageStyle = computed(() => ({ transform: `translate(${offsetX.value}px, ${offsetY.value}px) scale(${scale.value})` }));

type Positioned = { id: string; x: number; y: number };
const layout = ref<{ width: number; height: number; nodes: Positioned[]; edges: { key: string; path: string }[] }>(
	{ width: 280, height: 140, nodes: [], edges: [] },
);
const topologyKey = computed(() => props.run.order.map(id => {
	const node = props.run.nodes[id];
	return `${id}:${node?.dependencies.join(',') || ''}`;
}).join('|'));

function rebuildLayout() {
	const depth = new Map<string, number>();
	const visit = (id: string, stack: Set<string>): number => {
		if (depth.has(id)) return depth.get(id)!;
		if (stack.has(id)) return 0;
		const node = props.run.nodes[id];
		const next = new Set(stack); next.add(id);
		const level = node?.dependencies.length ? 1 + Math.max(...node.dependencies.map(parent => visit(parent, next))) : 0;
		depth.set(id, level);
		return level;
	};
	props.run.order.forEach(id => visit(id, new Set()));
	const rows = new Map<number, number>();
	const nodes = props.run.order.map(id => {
		const column = depth.get(id) || 0;
		const row = rows.get(column) || 0;
		rows.set(column, row + 1);
		return { id, x: 28 + column * 240, y: 28 + row * 120 };
	});
	const byId = new Map(nodes.map(node => [node.id, node]));
	const edges: { key: string; path: string }[] = [];
	for (const node of nodes) for (const parentId of props.run.nodes[node.id]?.dependencies || []) {
		const parent = byId.get(parentId);
		if (!parent) continue;
		const x1 = parent.x + 196, y1 = parent.y + 39, x2 = node.x, y2 = node.y + 39;
		edges.push({ key: `${parentId}->${node.id}`, path: `M ${x1} ${y1} C ${x1 + 28} ${y1}, ${x2 - 28} ${y2}, ${x2} ${y2}` });
	}
	layout.value = { width: Math.max(280, ...nodes.map(node => node.x + 220)),
		height: Math.max(140, ...nodes.map(node => node.y + 100)), nodes, edges };
}
watch(topologyKey, () => { rebuildLayout(); fit(); }, { immediate: true });
onMounted(fit);

function fit() {
	const width = viewport.value?.clientWidth || 700;
	const height = viewport.value?.clientHeight || 370;
	scale.value = Math.min(1, Math.max(0.35, Math.min(width / layout.value.width, height / layout.value.height)));
	offsetX.value = 10;
	offsetY.value = 10;
}
function zoom(factor: number) { scale.value = Math.min(2, Math.max(0.35, scale.value * factor)); }
function onWheel(event: WheelEvent) { zoom(event.deltaY < 0 ? 1.08 : 1 / 1.08); }
let dragging = false;
let lastX = 0, lastY = 0;
function onPointerDown(event: PointerEvent) {
	if ((event.target as HTMLElement).closest('button')) return;
	dragging = true; lastX = event.clientX; lastY = event.clientY;
	viewport.value?.setPointerCapture(event.pointerId);
}
function onPointerMove(event: PointerEvent) {
	if (!dragging) return;
	offsetX.value += event.clientX - lastX; offsetY.value += event.clientY - lastY;
	lastX = event.clientX; lastY = event.clientY;
}
function onPointerUp(event: PointerEvent) {
	dragging = false;
	if (viewport.value?.hasPointerCapture(event.pointerId)) viewport.value.releasePointerCapture(event.pointerId);
}
function statusClass(status?: string) { return `state-${(status || 'PENDING').toLowerCase()}`; }
function statusLabel(status?: string) {
	return ({ PENDING: '等待中', READY: '就绪', RUNNING: '执行中', REPAIRING: '修复中',
		SUCCEEDED: '已完成', FAILED: '失败', SKIPPED: '已跳过', CANCELLED: '已取消',
		INTERRUPTED: '已中断' } as Record<string, string>)[status || ''] || status || '等待中';
}
function typeLabel(type?: string) {
	return ({ DAG_SQL_QUERY: 'SQL 查询', DAG_YOY: '同比计算', DAG_RANK: '排名计算',
		DAG_SHARE: '占比计算', DAG_COMBINE: '结果汇总' } as Record<string, string>)[type || ''] || type || '任务';
}
</script>

<style scoped>
.dag-panel { border: 1px solid #d9e4e8; border-radius: 12px; background: #fff; color: #18313a; overflow: hidden; }
.dag-header { display: flex; justify-content: space-between; align-items: center; padding: 12px 16px; background: #f8fbfb; }
.dag-header strong { font-size: 14px; }.run-status { margin-left: 12px; color: #607681; font-size: 12px; }
button { cursor: pointer; }.dag-actions button, .canvas-toolbar button, .dag-details button { border: 1px solid #ccdce0; background: #fff; color: #275a66; border-radius: 6px; padding: 4px 9px; }
.dag-content { position: relative; border-top: 1px solid #e8eef0; }.gap-note { margin: 10px 14px 0; color: #9a5b13; font-size: 12px; }
.canvas-toolbar { display: flex; gap: 6px; padding: 9px 12px; border-bottom: 1px solid #edf2f3; }
.dag-viewport { height: 370px; overflow: hidden; touch-action: none; cursor: grab; background-color: #fcfefe; background-image: radial-gradient(#dce7e8 0.7px, transparent 0.7px); background-size: 18px 18px; }
.dag-viewport:active { cursor: grabbing; }.dag-stage { position: relative; transform-origin: top left; }.dag-edges { position: absolute; inset: 0; overflow: visible; }
.dag-edges path { fill: none; stroke: #9db9bd; stroke-width: 2; }
.dag-node { position: absolute; width: 196px; min-height: 78px; text-align: left; padding: 9px 11px; border-radius: 9px; border: 1px solid #cadde0; background: #fff; box-shadow: 0 2px 6px #1d46500d; display: grid; gap: 2px; color: #24404a; }
.dag-node strong { font-size: 13px; overflow: hidden; text-overflow: ellipsis; }.dag-node small { font-size: 11px; color: #67808a; }.node-status { font-size: 11px; display: flex; align-items: center; gap: 5px; color: #607681; }.status-dot { width: 7px; height: 7px; border-radius: 50%; background: #a6b6ba; }
.state-running, .state-repairing { border-color: #27a7a0; box-shadow: 0 0 0 2px #27a7a01c; }.state-running .status-dot, .state-repairing .status-dot { background: #16a69d; animation: pulse 1.4s infinite; }
.state-succeeded .status-dot { background: #199465; }.state-failed { border-color: #d77878; }.state-failed .status-dot { background: #d05252; }.state-skipped .status-dot, .state-cancelled .status-dot { background: #9ba6aa; }.node-time { position: absolute; right: 10px; top: 10px; color: #68818a; font-size: 10px; }
.dag-details { border-top: 1px solid #e8eef0; padding: 12px 16px; }.dag-details > div { display: flex; justify-content: space-between; }.dag-details dl { display: grid; grid-template-columns: 80px 1fr; gap: 6px 12px; font-size: 12px; margin: 10px 0 0; }.dag-details dt { color: #718791; }.dag-details dd { margin: 0; overflow-wrap: anywhere; }
@keyframes pulse { 50% { opacity: .35; transform: scale(.75); } }
</style>
