# 提醒展示后端

## 启动和查询

在云服务器项目目录中，沿用 `.env` 里的 Kafka 网络、Broker 和 `KAFKA_REMINDER_TOPIC`。首次启动前在 `.env` 给 `DISPLAY_MYSQL_PASSWORD` 设置一个密码。

```bash
docker compose --env-file .env -f compose.display.yaml up -d --build
curl 'http://127.0.0.1:8080/api/reminders?limit=10'
```

Compose 会同时启动展示服务和 MySQL 8.4。MySQL 数据保存在 `display-data` 数据卷。展示服务启动时建表，自己的 Kafka 消费组 `trade-push-display` 首次从当前最早可用的提醒开始读取。

查询接口默认返回最近入库的 50 条记录。可加 `busi_date=20261217`、`entrust_no=E1001` 筛选。查询有下一页时，响应带 `next_before_id`，把这个值作为下一次请求的 `before_id` 即可。端口默认绑定服务器本地的 `8080`，可通过 `DISPLAY_PORT` 调整。

## 处理顺序

1. `display/consume.go` 消费下游 Kafka 的 JSON 提醒。
2. `display/store.go` 将提醒写入 MySQL。入库成功后，消费协程提交该条记录的下一 Offset。数据库错误会中止当前消费进程，容器重启后从已提交位置续读。
3. `display/http.go` 按交易日、委托号查询提醒。浏览器刷新和查询都只读 MySQL。

MySQL 用 Topic、分区和 Offset 识别同一条 Kafka 消息。Offset 回放时保留已有行。同一委托在多窗口发布的提醒有各自的 Offset，会分别保留。无效的提醒 JSON 留日志后跳过。

## 监控

查询服务提供 `/metrics`。方案 A 或 B 开启现有 `monitoring` profile 后，Grafana 看板会显示展示消费组的 Lag、入库处理结果和从生成到可查询的延迟。历史提醒缺少生成时间时仍可入库和查询，延迟图统计有该时间的提醒。
