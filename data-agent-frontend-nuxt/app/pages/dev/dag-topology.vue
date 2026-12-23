<template>
	<main class="preview">
		<p>开发预览 · 固定测试数据，不连接模型或数据库</p>
		<h1>经营分析任务执行</h1>
		<ChatDagTopology v-if="run" :run="run" />
	</main>
</template>

<script setup lang="ts">
import ChatDagTopology from '~/components/chat/ChatDagTopology.vue';
import { applyDagEvent } from '~/utils/dagTopology';

definePageMeta({ layout: false });
if (!import.meta.dev) throw createError({ statusCode: 404 });

let run = applyDagEvent(null, {
	runId: 'dev-preview', executionVersion: 1, eventSeq: 1, type: 'PLAN_CREATED', status: 'PENDING',
	plan: [
		{ id: 'sales_current', type: 'DAG_SQL_QUERY', dependencies: [] },
		{ id: 'sales_previous', type: 'DAG_SQL_QUERY', dependencies: [] },
		{ id: 'growth', type: 'DAG_YOY', dependencies: ['sales_current', 'sales_previous'] },
		{ id: 'ranking', type: 'DAG_RANK', dependencies: ['sales_current'] },
		{ id: 'share', type: 'DAG_SHARE', dependencies: ['sales_current'] },
		{ id: 'report', type: 'DAG_COMBINE', dependencies: ['growth', 'ranking', 'share'] },
	],
});
for (const [index, nodeId, status] of [
	[2, 'sales_current', 'SUCCEEDED'], [3, 'sales_previous', 'SUCCEEDED'],
	[4, 'growth', 'SUCCEEDED'], [5, 'ranking', 'RUNNING'], [6, 'share', 'READY'],
] as const) {
	run = applyDagEvent(run, { runId: 'dev-preview', executionVersion: 1, eventSeq: index,
		type: `NODE_${status}`, nodeId, status, durationMillis: status === 'SUCCEEDED' ? 312 : undefined });
}
</script>

<style scoped>
.preview { max-width: 1100px; margin: 32px auto; padding: 0 24px; color: #18313a; font-family: Arial, sans-serif; }
.preview p { font-size: 12px; color: #728b92; }.preview h1 { font-size: 22px; margin: 8px 0 20px; }
</style>
