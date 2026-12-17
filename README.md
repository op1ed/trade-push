# 成交推送 Demo 启动手册

在云服务器的项目根目录执行。顺序是 **Kafka → 方案 A 或方案 B → 展示服务 → Mock 验收**，监控按正在测试的方案启动。A、B 使用独立消费组，但共用上游和结果 Topic，因此每轮只启动其中一套。

| `docker ps` 中的名称 | 负责什么 | 启动配置 |
| --- | --- | --- |
| `kafka` | 保存原始成交、中间成交和提醒结果 | 下文的 `docker run` |
| `trade-push-a-ingest-*`、`trade-push-a-aggregate-*` | 接入后通过内部 Kafka 重分区，再聚合发布 | `compose.yaml` |
| `trade-push-b-ingest-*`、`trade-push-b-aggregate-*` | 接入后通过 gRPC 直连聚合，再发布到 Kafka | `compose.grpc.yaml` |
| `trade-push-b-redis-*`、`trade-push-b-etcd-*` | 保存待确认成交，协调实例注册、路由和接管 | 随方案 B 启动 |
| `trade-push-display-display-*`、`trade-push-display-mysql-*` | 消费提醒并入库，提供查询接口和展示页 | `compose.display.yaml` |
| `*-prometheus-*`、`*-kafka-exporter-*`、`*-grafana-*` | 采集业务指标与消费积压，显示监控看板 | 所选方案的 `monitoring` 配置 |
| `trade-push-mock-mock-run-*` | 临时向上游 Topic 生成成交，发完退出 | `compose.mock.yaml` |

## 1. 核对 `.env`

下面的命令会在缺少 `.env` 时从示例创建。然后打开 `.env` 核对配置。

```bash
test -f .env || cp .env.example .env
```

核对下面这些值。`DISPLAY_MYSQL_PASSWORD` 换成你为展示服务设置的密码。复用已有 MySQL 数据卷时，使用该库初始化时设置的密码。

```dotenv
KAFKA_DOCKER_NETWORK=trade-network
KAFKA_BROKERS=kafka:9092
KAFKA_UPSTREAM_TOPIC=deal-raw
KAFKA_INTERNAL_TOPIC=deal-internal
KAFKA_REMINDER_TOPIC=deal-reminders
AGGREGATE_ENABLED=true
AGGREGATE_WINDOW=5s
DISPLAY_MYSQL_PASSWORD='填入你设置的密码'
```

## 2. 清理上一轮

先看当前有哪些 Compose 项目和容器。前一条显示项目名，后一条显示具体容器名和镜像。

```bash
docker compose ls -a
docker ps -a --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}'
```

按你启动过的部分执行对应的命令。这些 `down` 删除本项目的服务容器，数据库等数据卷会在再次启动时复用。

```bash
# 方案 A 的接入、聚合和监控。
docker compose --env-file .env --profile monitoring down --remove-orphans

# 方案 B 的接入、聚合、Redis、etcd 和监控。
docker compose --env-file .env -f compose.grpc.yaml --profile monitoring down --remove-orphans

# 展示服务和 MySQL。
docker compose --env-file .env -f compose.display.yaml down --remove-orphans

# 清理 Mock 项目里留存的容器。用 run --rm 发送的容器通常已自动移除。
docker compose --env-file .env -f compose.mock.yaml down --remove-orphans
```

前面单独用 `docker run` 建的 Kafka，也单独清理。如果列表里有确认属于本 Demo 的 `kafka` 容器，先停掉，再删除。

```bash
docker stop kafka
docker rm kafka
```

如果列表里还有旧版手动创建的同项目容器，也用 `docker stop 容器名` 和 `docker rm 容器名` 逐个处理。这里继续使用原有的 `trade-network`。

### 要从空数据开始时，额外清理数据卷

**删除数据卷会清掉其中的 Kafka 消息、消费 Offset 或展示历史。** 确认这些是可丢弃的 Demo 数据后，再根据 `docker volume ls` 的结果删除对应数据卷。重建空 Kafka 时，同时清掉展示服务的库和方案 B 的 Redis 备份。新 Topic 的 Offset 会重新开始，旧库里的同一 Topic、分区和 Offset 会让新提醒被当作旧记录。

```bash
# 列出现有数据卷，核对下方名称。
docker volume ls

# Kafka 数据与展示历史。
docker volume rm kafka-data trade-push-display_display-data

# 启动过方案 B 时，清除旧的待处理成交、注册及接管状态。
docker volume rm trade-push-b_redis-data trade-push-b_etcd-data
```

想连监控历史和 Grafana 登录设置一起清空时，再删除对应方案已有的监控卷。

```bash
# 方案 A 的监控历史和 Grafana 配置。
docker volume rm trade-push-a_prometheus-data trade-push-a_grafana-data

# 方案 B 的监控历史和 Grafana 配置。
docker volume rm trade-push-b_prometheus-data trade-push-b_grafana-data
```

## 3. 启动 Kafka 并建 Topic

检查 Docker 网络。首次使用才会创建 `trade-network`。

```bash
docker network inspect trade-network >/dev/null 2>&1 || docker network create trade-network
```

启动单节点 Kafka。项目容器通过同一网络访问 `kafka:9092`，`kafka-data` 保存 Kafka 数据。

```bash
docker run -d --name kafka --hostname kafka \
  --network trade-network --restart unless-stopped \
  -v kafka-data:/var/lib/kafka/data \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  -e KAFKA_LOG_DIRS=/var/lib/kafka/data \
  apache/kafka:4.1.2
```

创建三个 Topic，每个 3 个分区、1 个副本。`deal-raw` 接收 Mock 成交，`deal-internal` 供 A 在两段中台间传递，`deal-reminders` 保存展示服务消费的提醒。最后一条列出建好的 Topic，看到这三个名称即可继续。

```bash
for topic in deal-raw deal-internal deal-reminders; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1 || break
done

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

如果建 Topic 时 Kafka 还未就绪，可用 `docker logs --tail=50 kafka` 看启动日志，等 Broker 就绪后再执行建 Topic 的命令。

## 4. 启动中台，A 和 B 选一个

### 方案 A · 内部 Kafka

启动 `ingest` 和 `aggregate`。`ingest` 从 `deal-raw` 读原始成交并写入 `deal-internal`，`aggregate` 从 `deal-internal` 读成交、按窗口生成提醒，最后写入 `deal-reminders`。

```bash
docker compose --env-file .env up -d --build ingest aggregate
```

### 方案 B · gRPC 直连

如果 A 正在运行，先停掉 A 及其监控。测试 B 时，下面第二条会启动 `etcd`、`redis`、`ingest` 和两个 `aggregate` 实例。接入端通过 gRPC 分发，聚合端写入 Redis 后回执，并将生成的提醒发到 `deal-reminders`。两个聚合实例用于验证接管。

```bash
# 从 A 切换到 B 时执行。
docker compose --env-file .env --profile monitoring down

# 启动 B 的中台和依赖。
docker compose --env-file .env -f compose.grpc.yaml up -d --build --scale aggregate=2
```

从 B 换回 A 时，用 `docker compose --env-file .env -f compose.grpc.yaml --profile monitoring down` 停掉 B，再执行 A 的启动命令。保留 Kafka 数据时，新消费组首次启动会从最早可用位置读，比较结果时用本次 Mock 打印的委托号筛选。

## 5. 启动展示服务

启动 `display` 和 `mysql`。展示服务从 `deal-reminders` 消费并入库，网页查询 MySQL。这个命令适用于 A 和 B。

```bash
docker compose --env-file .env -f compose.display.yaml up -d --build
```

在自己电脑上另开终端，用平时登录云服务器的用户名和地址建立 SSH 转发。保持终端打开，再访问 [展示页](http://127.0.0.1:8080)。

```bash
ssh -N -L 8080:127.0.0.1:8080 用户名@服务器地址
```

## 6. 启动监控（按所选方案，可选）

下面每条都启动三项。Prometheus 存储服务指标，Kafka Exporter 采集消费组 Lag，Grafana 显示 **成交推送中台** 看板。选当前正在测试的那条。

```bash
# 正在测方案 A，Grafana 绑定服务器本地 3000 端口。
docker compose --env-file .env --profile monitoring up -d prometheus kafka-exporter grafana

# 正在测方案 B，Grafana 绑定服务器本地 3001 端口。
docker compose --env-file .env -f compose.grpc.yaml --profile monitoring up -d prometheus kafka-exporter grafana
```

在自己电脑上按下面的方式转发 3000 端口，然后打开 [方案 A 看板入口](http://127.0.0.1:3000)。测 B 时把命令中的两个 `3000` 都换成 `3001`，访问 [方案 B 看板入口](http://127.0.0.1:3001)。首次登录默认用户名和密码均为 `admin`，也可以在首次启动前设置 `GRAFANA_ADMIN_PASSWORD`。

```bash
ssh -N -L 3000:127.0.0.1:3000 用户名@服务器地址
```

## 7. 用 Mock 验收业务链路

如果要在 Grafana 看这一轮的吞吐量，等看板显示采集正常后再发 Mock。

手动发同一委托的三笔成交。Mock 打印委托号和交易日，用这两个条件在展示页查询。空闲链路、默认聚合开启和 5 秒窗口下，应看到一条汇总提醒，分笔数 3、数量 600、金额 6800.00、均价 11.33。

```bash
docker compose --env-file .env -f compose.mock.yaml run --rm --build mock manual -pieces=3
```

自动发送可用于观察持续流量。下面以目标每秒 100 笔原始成交发送 1000 笔。日志显示实际确认速率，发完后容器退出。

```bash
docker compose --env-file .env -f compose.mock.yaml run --rm --build mock auto -tps=100 -count=1000
```

## 查看运行状态

`docker ps` 列出当前运行中的全部容器。哪个模块反复重启，就看对应的日志。

| 查什么 | 命令 |
| --- | --- |
| Kafka Broker | `docker logs --tail=60 kafka` |
| A 的接入和聚合 | `docker compose --env-file .env logs --tail=60 ingest aggregate` |
| B 的接入、聚合和接管 | `docker compose --env-file .env -f compose.grpc.yaml logs --tail=60 ingest aggregate etcd redis` |
| 展示查询和数据库 | `docker compose --env-file .env -f compose.display.yaml logs --tail=60 display mysql` |
| 展示接口实际查到什么 | `curl 'http://127.0.0.1:8080/api/reminders?limit=5'` |

各模块的参数和统计口径见 [SCHEME-B.md](SCHEME-B.md)、[DISPLAY.md](DISPLAY.md)、[MOCK.md](MOCK.md) 和 [监控说明](monitoring/README.md)。
