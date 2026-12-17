# 成交提醒展示

## 启动和查询

在云服务器项目目录中，沿用 `.env` 里的 Kafka 网络、Broker 和 `KAFKA_REMINDER_TOPIC`。首次启动前在 `.env` 给 `DISPLAY_MYSQL_PASSWORD` 设置一个密码。

```bash
docker compose --env-file .env -f compose.display.yaml up -d --build
```

Compose 会同时启动展示服务和 MySQL 8.4。MySQL 数据保存在 `display-data` 数据卷。展示服务启动时建表，自己的 Kafka 消费组 `trade-push-display` 首次从当前最早可用的提醒开始读取。

在自己的电脑上建立 SSH 转发，保持终端打开，然后浏览 [http://127.0.0.1:8080](http://127.0.0.1:8080)。

```bash
ssh -N -L 8080:127.0.0.1:8080 用户名@服务器地址
```

页面可以按交易日和委托号筛选，点委托号查看原始提醒正文。默认每 5 秒刷新当前页，顶部开关控制自动刷新。入库时刻按北京时间显示。

`GET /api/reminders` 默认返回最近入库的 50 条记录。可加 `busi_date=20261217`、`entrust_no=E1001` 筛选。查询有下一页时，响应带 `next_before_id`，把这个值作为下一次请求的 `before_id` 即可。端口默认绑定服务器本地的 `8080`，可通过 `DISPLAY_PORT` 调整。

## 处理顺序

1. `display/consume.go` 消费下游 Kafka 的 JSON 提醒。
2. `display/store.go` 将提醒写入 MySQL。入库成功后，消费协程提交该条记录的下一 Offset。数据库错误会中止当前消费进程，容器重启后从已提交位置续读。
3. `display/http.go` 提供查询接口和嵌入展示程序的页面。`display/web/reminders.js` 调用查询接口，刷新和筛选都只读 MySQL。

MySQL 用 Topic、分区和 Offset 识别同一条 Kafka 消息。Offset 回放时保留已有行。同一委托在多窗口发布的提醒有各自的 Offset，会分别保留。无效的提醒 JSON 留日志后跳过。

## 监控

查询服务提供 `/metrics`。方案 A 或 B 开启现有 `monitoring` profile 后，Grafana 看板会显示展示消费组的 Lag、入库处理结果和从生成到可查询的延迟。历史提醒缺少生成时间时仍可入库和查询，延迟图统计有该时间的提醒。
