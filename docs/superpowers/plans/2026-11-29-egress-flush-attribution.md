# MQTTZero Egress Flush 成本归因执行计划

## 目标

在工具与诊断分支合入 `master` 后，测量 Flush、Pending 到达间隔和 CPU 热点；仅当证据支持时
验证“PUBLISH 编码与 Flush 共用一次连接写门”。

## 执行状态

- [x] 将 `perf/wsl-egress-validation` 合入并推送 `master`。
- [x] 从 `master` 创建 `perf/egress-flush-attribution`。
- [x] 增加同步/异步 Flush、输出、Pending 间隔和深度诊断。
- [x] 增加 Benchmark 内存快照与 JSON 字段。
- [x] 增加可选 `dotnet-trace` runner。
- [x] 安装固定版本 `dotnet-trace 10.0.750501`。
- [x] 完成 WSL CPU trace 与归因基线。
- [x] 完成 Linux kernel `cpu-sampling` 和方法级 sampled-thread trace。
- [x] 完成单写门候选测试、实现和 WSL 三轮 A/B。
- [x] 完成 Linux 三轮吞吐与正常延迟 A/B。
- [x] Linux 吞吐门禁失败后删除候选生产实现和候选测试。
- [x] 保留诊断、工具链、原始数据和失败报告。
- [ ] 合并候选到 `master`（未执行：候选被拒绝）。

## 决策

诊断确认 Encode+Flush 占 Egress Drain 的主要耗时，但写门获取不在 CPU 热点顶部。
单写门候选在 Linux 相对 MQTTZero 基线吞吐下降约 `3.0%`，相对 MQTTnet 仅 `0.866x`，
因此按计划删除。

完整证据见 `perf/baseline/egress-flush-attribution-2026-11-29.md`。
