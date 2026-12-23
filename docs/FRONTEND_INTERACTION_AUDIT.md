# DataAgent 前端交互验证

## 验证边界

- 源码版本：固定源码目录 `spring-ai-alibaba-DataAgent-27e7baa`。
- 单元/Store 测试：真实 Pinia Store 和真实 `graphService`，传输及消息持久化边界可控；不是浏览器测试。
- 浏览器测试：真实 Vue、Pinia、生产 `ChatMessageList`、`ChatWorkflowTimeline`、`ChatResultSet` 和浏览器原生 `EventSource`；后端使用隔离 fixture，SSE 回放此前真实 HTTP 测试捕获的事件，消息接口使用内存存储。因此这不是“真实模型 + 真实业务数据库”的端到端测试。
- 未修改后端业务源码，未新增依赖。

## 实际调用链

1. `chat.ts/sendMessage()` 先保存用户消息，再进入 `_sendGraphRequest()`。
2. `_sendGraphRequest()` 调用 `graphService.streamSearch()`。
3. `graphService` 通过原生 `EventSource` 连接 `/api/stream/search`：默认事件进入 `onMessage`；命名 `error` 事件进入错误回调；命名 `complete` 事件进入完成回调。
4. Store 将 `NODE_OUTPUT/TEXT`、`RESULT_SET` 等事件写入 `nodeBlocks`，`ChatWorkflowTimeline` 按步骤展示；只有 `requestOptions.showSqlResults=true` 时才渲染 `ChatResultSet`。
5. 正常终止时，Store 先结束流式 UI，再异步保存 timeline JSON 和可选 `FINAL_ANSWER`，成功后重新读取会话历史。
6. `selectSession()` 调用 `chatService.getSessionMessages()`；刷新后组件依靠后端返回的 timeline 消息恢复历史时间线。

## 原代码确认的问题

修改前的针对性测试结果为 6 项中 4 项失败：

1. `isStreaming=false` 位于消息保存完成之后。保存请求长时间不返回时，页面会无限加载。
2. SSE 的 `complete`、命名 `error` 和连接 `onerror` 没有共享的终止幂等保护，可能重复保存消息。
3. `EventSource` 在等待 Store 错误回调完成后才关闭；持久化挂起会让连接清理也挂起。
4. timeline 保存失败后仍重新读取历史并清空 `nodeBlocks`，导致当前页面上的安全拒绝提示消失。
5. 安全拒绝本身是普通 `NODE_OUTPUT/TEXT`，位于 SQL 执行步骤内；完成后默认折叠，步骤徽标仍显示“完成”，并不会使用错误横幅。

## 必要修改

### `app/stores/chat.ts`

- 增加单次请求级 `streamSettled`，阻止迟到消息和重复终止回调。
- `settleStream()` 在任何持久化等待之前清除 `isStreaming`、关闭流并重置报告加载状态。
- `persistStreamMessage()` 先把消息留在当前页面，再尝试保存；失败时保留本地消息。
- `finishPersistence()` 仅在保存成功时重新读取历史；避免旧请求清理新请求的时间线。
- 保留人工反馈场景的原有等待语义：正常 complete 且仍等待人工反馈时不提前清除流式状态；错误终止不保持等待。

### `app/services/graph/index.ts`

- 增加 `isCompleted` 和统一 `finishError()`。
- 在调用可能挂起的上层错误回调前先关闭 `EventSource`。
- `complete`、命名 `error`、连接错误和 JSON 解析错误只能有一个终止结果。
- 服务端错误文本解析与上层回调分离，避免上层回调抛异常后再次调用错误回调。

## 测试结果

### 自动化测试

- 修改前针对性 Store 测试：2 通过、4 失败，确认能复现挂起、重复和提示丢失。
- 修改后完整前端回归：8 个文件、27 项测试全部通过。
- 覆盖：正常 RESULT_SET、拒绝文本、刷新恢复、永久挂起保存、保存失败、本次终止幂等、迟到错误、网络断开、服务端错误、非法 JSON。
- 证据：`docs/audit-logs/frontend-unit-after.log`。

### 隔离浏览器验证

- 正常事件：完成后 `isStreaming=false`，时间线包含 SQL 生成、语义一致性校验、SQL 执行；结果集显示 `total=2`。
- 安全拒绝：拒绝原因为 `SQL 安全校验拒绝：Table access denied or unsupported table syntax (including CTE)`；展开时间线后可见，完成后 `isStreaming=false`，没有空白助手消息或重复时间线。
- 成功保存的正常查询和拒绝消息刷新后恢复。
- 保存请求永久不返回：UI 仍结束加载，拒绝时间线留在当前页面。
- 保存接口返回 500：UI 仍结束加载，拒绝时间线留在当前页面。
- 保存失败或永久挂起的本地兜底消息刷新后消失，因为服务端没有持久化成功；前端无法凭本地临时状态保证跨刷新恢复。

## 尚未覆盖与限制

- 没有再次调用真实付费模型，也没有在真实后端数据库上写入/读取聊天历史。
- 没有覆盖完整 Nuxt 页面壳、路由切换及多个浏览器并发会话；浏览器 fixture 挂载的是生产聊天组件与 Store。
- Graph SSE 普通断线仍不会自动恢复；连接错误会安全结束，但断线前尚未持久化的流式内容可能丢失。
- 拒绝原因默认折叠，且使用绿色“完成”徽标，信息可见性一般。本轮按要求未新增安全拒绝专用 UI。
- 没有为消息保存引入超时或重试；本次修复保证 UI 不被保存请求阻塞，但挂起的 HTTP Promise 仍可能留在后台直到浏览器/网络层终止。

