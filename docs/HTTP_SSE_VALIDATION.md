# HTTP / SSE 安全拒绝验证

日期：2026-11-18。未修改业务源码、模型配置、生产数据；未调用真实模型。新增测试与证据文件。

## 真实协议调用链

前端 data-agent-frontend-nuxt/app/stores/chat.ts:297 sendMessage 保存用户消息，构造 GraphRequest；335 起 _sendGraphRequest 设置流式状态；402 起调用 graphService.streamSearch。
前端 app/services/graph/index.ts:110 streamSearch 使用 EventSource，GET /api/stream/search；136 处理默认 message，154 处理命名 error，184 处理 complete 并关闭连接。
后端 controller/GraphController.java:49 streamSearch，参数 agentId、conversationId、threadId、query、humanFeedback、humanFeedbackContent、rejectedPlan、nl2sqlOnly；返回 text/event-stream。79 起过滤空展示文本，complete/error 与协议事件保留。
service/graph/GraphServiceImpl.java:166 handleNewProcess -> compiledGraph.stream -> 261 订阅 -> 366 handleNodeOutput -> 381 handleStreamNodeOutput。类型标记被转换成 textType，非空内容封装为 GraphNodeResponse，经 ServerSentEvent 发出。
314 handleStreamComplete：可选 FINAL_ANSWER，随后 event:complete 并 tryEmitComplete。错误走 handleStreamError，event:error 后结束。

## 事件区分

SSE event 名称和 JSON eventType 是两个字段。默认 SSE message 承载 NODE_OUTPUT、FINAL_ANSWER、HUMAN_FEEDBACK_REQUIRED。命名 complete/error 用于流的结束和异常。
JSON 包含 agentId、threadId、eventType、stepId、attempt、nodeName、textType、text、error、complete。文本类型包含 TEXT、SQL、RESULT_SET 等。

安全拒绝不是异常 error：SqlExecuteNode.safetyRejection -> FluxUtil 流文本 -> GraphService 的普通 NODE_OUTPUT/TEXT -> 前端按 stepId 分组为 SQL 执行时间线。拒绝状态本身不会直接序列化发送；原因通过节点产生的文本传递。END 后发送 complete。
前端 stores/chat.ts:409 FINAL_ANSWER 单独缓存；417 起普通输出形成 nodeBlocks；493 起完成回调保存 timeline；521 起关闭流式状态；535 起关闭连接、重新读取历史并清空实时 nodeBlocks。ChatWorkflowTimeline.vue:268 区分普通文本和 RESULT_SET。拒绝不会自动变成独立 error 卡片。

## 本轮实际验证范围

新增 SqlSafetyHttpSseIntegrationTest：真实本机 TCP 随机端口 + Spring WebFlux 编码 + 真实 GraphController + 真实 GraphServiceImpl + 编译后的 SQL 子图 + 真实 SqlExecuteNode/SqlSafetyPolicy/SqlExecutor/H2。

测试替身：模型服务固定输出、Agent 配置、Accessor 到真实 SqlExecutor 的适配、记忆/追踪/checkpoint 外围。测试准备节点注入计划与 Schema；PLAN_EXECUTOR_NODE 是结束边界。不启动完整应用，不覆盖 RAG 或真实计划器。

正常场景从 SQL 生成节点进入，生成固定合法 SQL，语义固定通过；独立 H2 两条订单，JDBC 实际返回 total=2。
拒绝场景直接进入真实 SQL 执行节点，最终 SQL 引用真实存在但不在白名单的 secrets；检查执行前安全拒绝到 END，而不是经过语义节点的生成重试。

两个 HTTP 测试通过，Failures=0、Errors=0。均 HTTP 200、Content-Type text/event-stream；均只有一次 complete，HTTP body 在20秒超时前正常读完。正常场景 JDBC=1；拒绝 JDBC=0，只有执行节点，拒绝原因输出一次，无 event:error，无空展示文本。

## 前端服务回放

tools/local/replay-http-sse.mjs 使用 Node 内置 TypeScript 转换加载真实前端 graphService，对捕获的真实 HTTP 帧逐一回放；EventSource 传输为测试实现。这不是浏览器或 Vue 集成测试。

正常：12个展示事件、1次完成、0次错误、1次关闭。拒绝：3个展示事件、拒绝原因1次、1次完成、0次错误、1次关闭。完成后模拟网络 error 不会再次触发错误回调。

## 观察与限制

- 未运行真实 Vue 页面、Pinia store、聊天消息持久化接口，不能宣称已验证页面无无限加载或重复历史消息。
- 完成回调先 await saveMessage，之后才清除 isStreaming；若保存请求一直不结束，存在加载状态不能及时清除的可能，仅静态观察，未复现。
- 完成后的时间线默认折叠除报告节点外的步骤；安全拒绝原因可能需要展开 SQL 执行步骤才能看到。这是源码行为，未做浏览器视觉验证。
- 未覆盖网络中断/重连、并发会话、人工反馈、反向代理缓冲、完整应用上下文和真实模型调用。
- 本轮随机端口服务器在测试结束后关闭。开始检查时3000和8065均未监听；未向任何现有付费模型服务提交问题。

## 证据

- docs/audit-logs/http-sse-integration.log
- docs/audit-logs/http-sse-allowed.txt
- docs/audit-logs/http-sse-denied.txt
- docs/audit-logs/frontend-sse-replay.json
- data-agent-management/src/test/java/com/alibaba/cloud/ai/dataagent/integration/SqlSafetyHttpSseIntegrationTest.java
- tools/local/replay-http-sse.mjs
