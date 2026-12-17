# Mock 成交源

先运行方案 A 或 B 和展示服务。在云服务器项目目录沿用现有 `.env`。Mock 使用上游成交 Topic `KAFKA_UPSTREAM_TOPIC`，按现有 `DealMsgEvent` 协议发送 JSON。

## 手动验证

```bash
docker compose --env-file .env -f compose.mock.yaml run --rm --build mock manual -pieces=3
```

命令打印交易日、委托号和每笔已确认的成交。三笔成交共用同一客户、委托和证券，数量和价格分别为 100 股 × 10 元、200 股 × 11 元、300 股 × 12 元。聚合开启且三笔进入同一窗口时，用打印的委托号在展示页查询，应看到一条分笔数为 3、数量为 600、金额为 6800.00、均价为 11.33 的汇总提醒。

`-pieces=1` 发送单笔成交。`-gap=6s` 可以配合默认 5 秒窗口验证跨窗分笔。手动默认采用 `no-key`，上游 Topic 有多个分区时，分笔按分区轮转。

## 自动发送

```bash
docker compose --env-file .env -f compose.mock.yaml run --rm --build mock auto -tps=100 -count=1000
```

`-tps` 表示**每秒原始成交笔数**。Mock 随机生成单笔和多笔委托，从 78 个模拟证券名称中为每个委托挑选一个，同一委托的分笔沿用这个名称和代码。日志显示 Kafka 确认的条数与实际 TPS。达到 `-count` 后结束，省略 `-count` 可持续发送并用 `Ctrl+C` 停止。

| `-source` | 上游 Kafka Key |
| --- | --- |
| `no-key` | 留空，分区轮转 |
| `client-key` | 客户号 |
| `entrust-key` | 委托号 |
| `mixed` | 每个委托随机选一种策略，默认用于自动发送 |
