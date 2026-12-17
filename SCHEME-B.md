# 方案 B · gRPC 直连

## 云服务器启动

在项目目录沿用方案 A 的 `.env`。B 使用自己的消费组 `trade-push-ingest-b`，消费 `KAFKA_UPSTREAM_TOPIC`，输出到 `KAFKA_REMINDER_TOPIC`。两套服务都在运行时会各自消费并发布一份提醒，比较时一次运行一套。

```bash
docker compose --env-file .env -f compose.grpc.yaml up -d --build --scale aggregate=2
```

两个聚合实例用来验证故障接管。只跑主链路时可省略 `--scale aggregate=2`。Compose 会在内部网络启动 Redis 和 etcd，并给它们分别保存数据卷。B 的消费组第一次启动时从上游最早可用的 Offset 开始消费。

加上 `--profile monitoring` 可打开 B 的监控。Grafana 从云服务器的 `127.0.0.1:3001` 访问，SSH 转发方式与方案 A 一样。看板上可看到上游消费组 Lag、gRPC 分发结果、接管读入量以及共用的聚合指标。

## 调用顺序

| 环节 | 代码入口 | 行为 |
| --- | --- | --- |
| 接入 | `cmd/ingest-grpc/main.go` | 复用上游 Kafka 分区组批。`direct/dispatch.go` 按交易日和委托编号路由，同一实例收到一批，接入核对来源回执后推进 Offset。无在线实例时等待路由，Offset 保持在已完成的位置。 |
| 接收 | `direct/receive.go` | 预留输入位置，按 Topic、分区和 Offset 幂等写入本实例 Redis Hash。写入成功后回执，新接收的记录交给聚合窗口。 |
| 聚合与发布 | `direct/aggregate.go` | 正常成交与接管成交共用每实例一条 `aggregate.RunPipeline`。Kafka 首发或重试确认成功后，按该条提醒清理 Redis 中的关联记录。 |
| 发现与接管 | `registry/etcd.go`、`direct/recover.go` | 监听 etcd 租约变化，启动时和每 5 秒巡检。通过事务认领离线实例，分批读入原有 Hash。接管者离线后，由下一实例继续处理这个 Hash。 |

gRPC 的请求和回执用 JSON，Go 的 `[]byte` 字段以 base64 携带原始成交 JSON。接收时只处理来源和备份，封窗时解析成交业务字段。

## 验证要点

先发同一委托的两笔成交，确认收到一条汇总提醒。验证接管时可以先把窗口调长，让成交已回执并写入 Redis，再中止持有该窗口的聚合容器。另一实例在租约到期后应打印 `接管聚合备份`，生成提醒并在 Kafka 确认后清理原实例的 Hash。两个实例连续中止时，后来启动的实例也会巡检 Redis。

接入端首发失败会入后台队列，耗尽重试后记日志。聚合端发布耗尽重试时，备份继续保存在 Redis，当前持有者离线后可被接管。确认响应丢失、清理失败或接管重放可能产生重复提醒，接管后按实际接收时刻重新归窗。Redis 默认 AOF 每秒同步，恢复范围以 Redis 实际留存为准。
