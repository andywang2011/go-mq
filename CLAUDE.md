# go-mq AI 开发上下文

> 单一事实源（中文）。`AGENTS.md` 是指向本文件的符号链接。
> monorepo 规则见 [../AGENTS.md](../AGENTS.md)；建库/发布规范见 [../docs/GO_LIBS.md](../docs/GO_LIBS.md)；职责索引见 [../GO_MODULES.md](../GO_MODULES.md)。

## 定位

- 一个仓库、四个 Go module（原 go-mq / go-kafka / go-nsq / go-rabbitmq 合并，旧三个仓库已弃用）：

| module | 路径 | 说明 |
|---|---|---|
| `github.com/andywang2011/go-mq` | 根 | 与 broker 无关的 `Producer` / `Consumer` / `Message` / `Middleware`；go.mod 无任何 broker SDK |
| `.../go-mq/kafka` | `kafka/` | IBM Sarama 薄封装：同步/异步 Producer、GroupConsumer、DLQ、重试；`kafka/mqadapter` 适配 `mq` 接口 |
| `.../go-mq/nsq` | `nsq/` | NSQ 薄封装：Producer（含 failover）、Consumer、重试；`nsq/mqadapter` |
| `.../go-mq/rabbitmq` | `rabbitmq/` | AMQP 薄封装：Producer（confirm）、Consumer、重新投递上限；`rabbitmq/mqadapter` |

- 驱动 module 只依赖根 module，互不依赖；根 module 不得 import 驱动。
- 嵌套 module 独立 tag：根 `vX.Y.Z`，驱动 `kafka/vX.Y.Z` 等。**打 tag 由人做，且先根后驱动。**

## Commands

```bash
# 四个 module 各自构建与测试
for d in . kafka nsq rabbitmq; do (cd $d && go build ./... && go test -race ./...); done
go doc ./kafka
```

## 设计约束（各 doc.go 为事实源）

- 调用方注入 `Config`；无 viper / 不读环境变量 / 无 `log.Fatal` / 无包级单例。
- `New*` 返回接口，`mock_test.go` 提供 fake；每个 I/O 方法带 `context.Context`。
- **禁在 `init`/`New` 里自动 Start**；生命周期归调用方进程（demo-script cmd）。
- Secure defaults：TLS 优先；rabbitmq 拒绝 guest/guest；kafka 明文/跳过校验需显式开关；nsq 用 `TLSConfig`/`AuthSecret` 开 TLS 与鉴权（不设则明文，仅限可信网络）。
- 各 Config 必须有 `String`/`GoString`/`LogValue` 脱敏（密码、含凭据的 URL、TLS 私钥、AuthSecret）。
- 重试 / DLQ / 重新投递 / handler 错误语义是行为契约，改动走 CHANGELOG + major。
- 投递语义不承诺 exactly-once，消费者必须幂等（见 README Delivery semantics）。

## 改库规则

- 公共 API 破坏性变更 → 对应 module 的 CHANGELOG + major；行为变更同样提醒人打 tag；不碰应用侧 go.mod、不加 replace。
- README 仅四段（Install / Quick start / Examples / License）；Quick start 与 `example_test.go` 逐字一致。
- 测试：构造成败 / happy path / 重试 / DLQ / 幂等 Close；集成测试可用 testcontainers，禁依赖 monorepo 业务应用。
- 不提交 `cover.out` / `.env` / 凭证；导出标识符英文 godoc。

## 文档索引

[doc.go](doc.go) · [README.md](README.md) · [CHANGELOG.md](CHANGELOG.md) · [kafka/](kafka/) · [nsq/](nsq/) · [rabbitmq/](rabbitmq/)
