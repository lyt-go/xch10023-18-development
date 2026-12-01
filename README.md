# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 离线交班

节点交接在逐笔登记之外，另提供整份离线交班包的导入入口（前缀 `/api/offline-handover`，独立库 `runtime/offline_handover.sqlite3`）：

- `POST /responsibilities` 登记某节点负责过的序号区段；导入只受理交出节点负责过的区段，越界序号整包拒收（HTTP 409）并回滚。
- `POST /packages` 导入离线交班包（含多份整份文件与逐笔条目），幂等签发离线交班受理单：同文件同序号重复提交只接纳一次并可回查；不同文件的相同序号分别保留为各自来源。
- `POST /confirmations` 接手节点确认序号结果；已确认进度必须保留，冲突结果返回 409 不覆盖。
- `GET /sequences/{seq}` 查询某序号的全部来源（离线包条目 + 接手确认），不同结果会标记为争议。
- `GET /nodes/{node}/workable` 返回节点可办范围：已划交区段进入接手可办，未交付且未划交区段保留原班补办责任；空缺与争议会截断连续区段，不会被连成一段跨过去。
- `GET /progress` 消费进度读取受理单登记的可继续序号（`resumable_seq`）。
- `GET /packages`、`GET /packages/{package_code}`、`GET /files` 回查已收的受理单、文件与节点。

断线合并示例（旧节点 H18 恢复联网，迟到 40/42/43，接手 H19 已确认 42 的另一份结果）：先导入三条，受理单把可继续序号停在空缺 41、并把 42 标为争议；补传 41 后，40-41 连续干净办结、可继续序号推进到争议点 42；重新提交初次文件时 42 的两份来源仍分别可查，41 只被接纳一次。
