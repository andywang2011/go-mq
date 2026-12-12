---
name: go-mq-dev
description: >-
  Modify, extend, or fix the go-mq repository: the broker-agnostic mq interfaces
  and the nested kafka, nsq and rabbitmq driver modules. Use when the user asks
  to change go-mq itself (config knobs, retry/DLQ/redelivery behavior, adapters)
  or a defect is found while using it. Not for writing demo-script consumers.
---

# go-mq 库开发

事实以 [CLAUDE.md](../../../CLAUDE.md) 为单一事实源；通用规范见 [docs/GO_LIBS.md](../../../../docs/GO_LIBS.md)。

## Hard rules

- 根 module 不得 import 驱动；驱动之间互不依赖。
- `New*` 返回接口；禁在 init/New 自动 Start；生命周期归调用方进程。
- 无 viper / 不读 env / 无 Fatal / 无单例；Config 由调用方注入；TLS 优先。
- 重试/DLQ/重新投递语义是行为契约，改动 = 破坏性 → CHANGELOG + major。
- 提醒人打 tag（根先、驱动后）；不碰应用侧 go.mod。

## 流程

1. 读对应 module 的 doc.go + `go doc ./<driver>`。
2. 实现 + 测试（mock_test.go 模式）。
3. 同步 doc.go / example_test.go / CHANGELOG.md。
4. 四个 module 各自 `go build ./... && go test -race ./...`。
5. 列出 demo-* 需要跟进的点。
