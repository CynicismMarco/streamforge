# StreamForge

StreamForge 是一个轻量、配置驱动的 Apache Flink 流处理工具箱。它把作业启动、分层配置、常用连接器和可复用的参考作业整理成清晰的 Maven 多模块工程，可以作为实时数据项目的起点，也可以只取其中某个模块使用。

English introduction is available at the [end of this document](#english).

## 特性

- **统一启动器**：实现 `StreamJob` 并通过 Java SPI 注册，即可用同一个入口按名称启动任意作业。
- **分层配置**：classpath 默认配置、环境配置、外部配置文件、命令行参数逐层覆盖。
- **环境变量占位符**：支持 `${DB_PASSWORD}` 和 `${DB_PASSWORD:default}`，避免把密钥写进仓库。
- **通用连接器**：Kafka、JDBC、Redis、Elasticsearch、HBase。
- **可靠性模式**：checkpoint 触发 flush、侧输出死信、批量重试、Kafka exactly-once。
- **参考作业**：事件转发、日志解析去重、业务链聚合与超时。
- **工程规范**：Java 17、Flink 1.18.1、JUnit 5、Maven Shade、GitHub Actions。

## 模块

```text
streamforge
├── streamforge-core                 作业接口、配置、SPI 启动器、JSON 工具
├── streamforge-connectors
│   ├── connector-kafka              Kafka Source / Sink，JSON 序列化
│   ├── connector-jdbc               批量 JDBC Sink + 定时 JDBC 轮询 Source
│   ├── connector-redis              单机 Pipeline Sink + 集群 Sink
│   ├── connector-elasticsearch      Bulk Elasticsearch Sink
│   └── connector-hbase              Buffered HBase Sink
└── streamforge-examples
    ├── event-forwarder              事件解析、校验、转发、死信
    ├── log-parser                   日志级别过滤、去重、状态 TTL
    └── chain-aggregator             链式状态、处理时间定时器、超时侧输出
```

## 环境要求

- JDK 17
- Maven 3.9+
- Apache Flink 1.18.x

## 构建与测试

```bash
mvn clean verify
```

只运行测试：

```bash
mvn test
```

构建完成后，每个示例模块的 `target/` 下会生成可直接提交的 shaded Jar。

## 运行作业

### 提交到 Flink

```bash
flink run \
  -c io.github.cynicismmarco.streamforge.core.JobLauncher \
  streamforge-examples/event-forwarder/target/event-forwarder-0.1.0.jar \
  --job event-forwarder \
  --env prod
```

### 在 IDE 中运行

将 `JobLauncher` 设为启动类，程序参数填写：

```text
--job event-forwarder --env local
```

`flink-streaming-java` 和 `flink-clients` 在示例模块中是 `provided` 依赖：IDE 和测试可以直接使用，提交到集群时由 Flink 运行时提供。

### 查看可用作业

启动器会通过 `ServiceLoader` 发现 classpath 中所有 `StreamJob`。注册文件位于：

```text
src/main/resources/META-INF/services/io.github.cynicismmarco.streamforge.core.StreamJob
```

## 配置

### 覆盖顺序

从低到高：

1. classpath 中的 `/streamforge.properties`
2. classpath 中的 `/streamforge-{env}.properties`
3. `--conf` 指定的外部文件（会**取代**前两项）
4. 命令行参数，例如 `--kafka.bootstrap.servers host:9092`

环境由 `--env` 或配置项 `streamforge.env` 指定，默认 `local`。作业名由 `--job` 或 `streamforge.job` 指定。

命令行支持两种写法：

```text
--kafka.bootstrap.servers host:9092
--kafka.bootstrap.servers=host:9092
```

### 占位符

```properties
jdbc.password=${DB_PASSWORD}
jdbc.url=${DB_URL:jdbc:postgresql://localhost:5432/app}
```

`${NAME}` 会依次读取 JVM 系统属性和环境变量；没有默认值且无法解析时，作业在启动前直接失败。

### 敏感值

`JobConfig.toString()` 会对包含 `password`、`secret`、`token`、`credential` 的键做脱敏。日志中不会输出真实密钥。

### Flink 运行参数

`FlinkEnvironmentConfigurer` 会统一应用并行度、checkpoint 和重启策略：

```properties
flink.parallelism=2
flink.checkpoint.interval.ms=30000
flink.checkpoint.mode=exactly-once
flink.checkpoint.timeout.ms=60000
flink.checkpoint.min-pause.ms=5000
flink.checkpoint.max-concurrent=1
flink.checkpoint.storage=file:///data/checkpoints
flink.checkpoint.externalized=retain-on-cancellation
flink.restart.fixed-delay.count=3
flink.restart.fixed-delay.interval.ms=10000
```

`flink.checkpoint.interval.ms` 不设置或为 0 时不开启 checkpoint；旧键 `checkpoint.interval.ms` 仍然兼容。`flink.checkpoint.externalized` 可选 `none`、`retain-on-cancellation`、`delete-on-cancellation`。

### Kafka 认证参数

Kafka 客户端参数通过前缀透传，SASL/SSL 配置不需要额外代码：

```properties
kafka.input.property.security.protocol=SASL_SSL
kafka.input.property.sasl.mechanism=PLAIN
kafka.input.property.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass";
kafka.output.property.security.protocol=SASL_SSL
kafka.output.property.sasl.mechanism=PLAIN
kafka.output.property.sasl.jaas.config=...
```

## 参考作业

### event-forwarder

读取 Kafka 中的 JSON 事件，校验 `id` 和 `type`，然后写入 Kafka、JDBC 或 Redis。格式错误的事件进入侧输出，可写入死信 Topic 或记录日志。

```properties
streamforge.job=event-forwarder
kafka.bootstrap.servers=localhost:9092
kafka.input.topic=streamforge.events.in
kafka.input.group=streamforge-event-forwarder
kafka.input.starting-offsets=earliest
kafka.output.topic=streamforge.events.out
sink.type=kafka
```

`sink.type` 可选 `kafka`、`jdbc`、`redis`。JDBC 模式需要提供 `jdbc.url`、`jdbc.sql` 和对应驱动；Redis 模式需要 `redis.host`。

### log-parser

读取 JSON 日志，按级别过滤，在时间窗口内按 `traceId`（缺失时使用 logger + message）去重，再写入 Kafka、Redis 或控制台。

```properties
streamforge.job=log-parser
kafka.bootstrap.servers=localhost:9092
kafka.input.topic=streamforge.logs
kafka.input.group=streamforge-log-parser
log.levels=ERROR
dedup.window.ms=60000
sink.type=kafka
kafka.output.topic=streamforge.logs.errors
```

### chain-aggregator

按 `chainId` 聚合业务链步骤。所有预期步骤到齐后输出 `COMPLETED`；任一步骤失败输出 `FAILED`；超时通过侧输出发出 `TIMEOUT`。状态带 TTL，完成后迟到的同 key 事件会被忽略。

```properties
streamforge.job=chain-aggregator
kafka.bootstrap.servers=localhost:9092
kafka.input.topic=streamforge.chains
kafka.input.group=streamforge-chain-aggregator
chain.expected-steps=validate,reserve,confirm
chain.timeout.ms=300000
chain.state.ttl.ms=86400000
sink.type=kafka
kafka.output.topic=streamforge.chains.results
```

可选的侧输出 Topic：

```properties
chain.timeout.topic=streamforge.chains.timeouts
chain.dead-letter.topic=streamforge.chains.invalid
```

## 连接器

| 连接器 | 能力 | 可靠性说明 |
| --- | --- | --- |
| Kafka Source | 多 Topic、起始位点、消费者参数透传 | 与 Flink checkpoint 配合实现一致消费 |
| Kafka Sink | JSON 序列化、at-least-once、exactly-once | exactly-once 需要事务前缀 |
| JDBC Source | 定时 SQL 轮询、ResultSet 映射 | 适合维表/配置表，建议单并行度后 broadcast |
| JDBC Sink | 批量写入、失败重连与重试 | checkpoint 前 flush，至少一次 |
| Redis Sink | Pipeline 写入、TTL、批量 flush | checkpoint 前 flush，至少一次 |
| Redis Cluster Sink | JedisCluster 直写、连接池、TTL | 按 key 幂等，由 checkpoint 重放 |
| Elasticsearch Sink | Bulk 写入、Basic Auth、可选 refresh | bulk 错误会显式抛出 |
| HBase Sink | BufferedMutator、单列写入 | checkpoint 前 flush，至少一次 |

连接器只负责通用读写，不包含任何业务字段、表结构或机构特定逻辑。JDBC 驱动、Elasticsearch 集群和 HBase 表由使用方自行提供。

### JDBC 轮询源

```java
JdbcPollingSource<Dimension> source = JdbcSourceBuilder.<Dimension>builder()
        .url(config.getRequired("jdbc.url"))
        .username(config.get("jdbc.username"))
        .password(config.get("jdbc.password"))
        .driverClassName(config.get("jdbc.driver"))
        .sql("SELECT id, name FROM dimension")
        .intervalMs(60_000)
        .rowMapper(resultSet -> new Dimension(
                resultSet.getString("id"),
                resultSet.getString("name")))
        .build();

env.addSource(source)
        .setParallelism(1)
        .broadcast(dimensionDescriptor);
```

### Redis 集群

```java
RedisClusterSink<Event> sink = RedisClusterSinkBuilder.<Event>builder()
        .nodes("redis-1:6379,redis-2:6379,redis-3:6379")
        .password(config.get("redis.password"))
        .maxTotal(16)
        .keyMapper(event -> "event:" + event.id)
        .valueMapper(JsonUtils::toJson)
        .build();

events.addSink(sink);
```

## 新增作业

1. 实现 `StreamJob`：

```java
public final class MyJob implements StreamJob {

    @Override
    public String name() {
        return "my-job";
    }

    @Override
    public void validate(JobConfig config) {
        config.getRequired("kafka.bootstrap.servers");
    }

    @Override
    public void run(JobContext context) throws Exception {
        StreamExecutionEnvironment env = context.environment();
        // 构建 DataStream...
        env.execute("my-job");
    }
}
```

2. 注册 SPI：

```text
src/main/resources/META-INF/services/io.github.cynicismmarco.streamforge.core.StreamJob
```

内容为作业类的全限定名。同一个 Jar 可以注册多个 `StreamJob`，通过 `--job` 选择，适合把同一领域的多个作业打进一个交付物。

3. 增加 `streamforge.properties`，并使用 `maven-shade-plugin` 打包。可参考任意一个示例模块的 `pom.xml`。

更细的模块依赖、配置模型和连接器可靠性说明见 [docs/architecture.md](docs/architecture.md)。

## 设计约定

- 作业通过 `validate` 在创建执行环境前快速失败。
- 解析失败的数据不拖垮主流程，统一走侧输出。
- 所有有状态 Sink 在 checkpoint 前 flush，保证可重放。
- 状态使用 TTL，避免长期运行后无限增长。
- 配置键使用点号分层，连接器参数通过前缀透传，例如 `kafka.input.property.security.protocol`。
- 示例代码保持业务中性，不包含公司、机构、表名或内部接口。

## Roadmap

- [x] 核心启动器与分层配置
- [x] Kafka / JDBC / Redis 连接器
- [x] Elasticsearch / HBase 连接器
- [x] 事件转发、日志解析、链式聚合示例
- [ ] Docker Compose 本地演示环境
- [ ] 基于 Testcontainers 的连接器集成测试

## License

[Apache License 2.0](LICENSE)

---

## English

StreamForge is a lightweight, configuration-driven Apache Flink toolkit. It provides:

- a ServiceLoader-based `StreamJob` launcher with fail-fast validation;
- layered configuration (classpath defaults, environment overlay, external file, CLI overrides) with `${ENV_VAR:default}` placeholders;
- Kafka, JDBC (batch sink and polling source), Redis (standalone and cluster), Elasticsearch and HBase connectors;
- a Flink environment configurer for parallelism, checkpoints, checkpoint storage and restart strategy;
- three reference jobs: event forwarding, log parsing/deduplication and chain aggregation with timers and side outputs;
- a Maven multi-module layout on Java 17 and Flink 1.18.1.

### Quick start

```bash
mvn clean verify
flink run -c io.github.cynicismmarco.streamforge.core.JobLauncher \
  streamforge-examples/event-forwarder/target/event-forwarder-0.1.0.jar \
  --job event-forwarder --env prod
```

Configuration is resolved in this order: `/streamforge.properties`, `/streamforge-{env}.properties`, `--conf <file>`, then CLI arguments. Use `--job` to select a job and `--env` to select an environment profile.

All code is business-neutral: no organization-specific schemas, table names or internal endpoints are included.
