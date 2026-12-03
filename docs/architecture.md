# 架构说明

## 1. 目标

StreamForge 解决的是 Flink 项目里反复出现的工程问题，而不是某一类业务问题：

- 作业如何被统一发现和启动；
- 配置如何分层、如何安全地引用密钥；
- Kafka、JDBC、Redis、Elasticsearch、HBase 的读写如何保持一致的行为；
- 解析失败、超时、重复数据如何进入可观测的旁路；
- 示例代码如何保持业务中性，方便二次开发。

## 2. 模块依赖

```text
streamforge-examples
        |
        v
streamforge-connectors
        |
        v
streamforge-core
```

- `streamforge-core` 只依赖 Flink 的 `provided` API、Jackson 和 SLF4J，不依赖任何连接器。
- 每个 `connector-*` 依赖 `core` 和 Flink `provided` API，只引入自己需要的客户端。
- 每个示例依赖 `core`、所需连接器和 Flink `provided` API，通过 shade 生成可提交的 Jar。

## 3. 作业生命周期

`JobLauncher.execute` 的顺序：

1. `JobConfig.load(args)` 解析命令行、加载配置文件并解析占位符。
2. 读取 `streamforge.job`，缺失时按配置错误退出。
3. 通过 `ServiceLoader` 发现全部 `StreamJob`，按名称匹配。
4. 调用 `StreamJob.validate(config)`，在创建执行环境前快速失败。
5. 创建 `JobContext`，把配置写入 Flink 的 `GlobalJobParameters`。
6. 调用 `StreamJob.run(context)`，作业内部构建 DataStream 并执行 `env.execute(...)`。

退出码：

| 退出码 | 含义 |
| --- | --- |
| 0 | 作业成功提交/执行 |
| 1 | 运行期异常 |
| 2 | 配置缺失或非法 |

## 4. 配置模型

配置来源从低到高：

1. classpath `/streamforge.properties`
2. classpath `/streamforge-{env}.properties`
3. `--conf` 外部文件（取代前两项）
4. 命令行参数

`${NAME}` 先查 JVM 系统属性，再查环境变量；`${NAME:default}` 在找不到时使用默认值。没有默认值且无法解析时直接抛出 `ConfigurationException`。

连接器参数通过前缀透传，例如：

```properties
kafka.input.property.security.protocol=SASL_SSL
kafka.output.property.linger.ms=20
```

这样不需要为每个 Kafka 客户端参数增加一个专用配置键。

### Flink 运行参数

`FlinkEnvironmentConfigurer` 统一处理并行度、checkpoint 和重启策略：

- `flink.parallelism`
- `flink.checkpoint.interval.ms`（兼容旧键 `checkpoint.interval.ms`）
- `flink.checkpoint.mode`
- `flink.checkpoint.timeout.ms`
- `flink.checkpoint.min-pause.ms`
- `flink.checkpoint.max-concurrent`
- `flink.checkpoint.storage`
- `flink.checkpoint.externalized`
- `flink.restart.fixed-delay.count`
- `flink.restart.fixed-delay.interval.ms`

这样作业代码只关注数据流，运行参数可以通过环境配置或命令行统一调整。

## 5. 连接器语义

| 连接器 | 读写方式 | checkpoint 行为 | 失败行为 |
| --- | --- | --- | --- |
| JDBC Source | 定时 SQL 查询 | 不参与状态恢复，重启后重新全量读取 | 连接失效时重建连接；异常交由 Flink 重启策略 |
| Kafka Sink | Producer / 事务 | 参与 Flink checkpoint | exactly-once 需要事务前缀 |
| JDBC Sink | PreparedStatement batch | 快照前 flush | 回滚、重连、有界重试 |
| Redis Sink | Jedis Pipeline | 快照前 sync | 由 checkpoint 重放保证至少一次 |
| Redis Cluster Sink | JedisCluster 直写 | 无缓冲，写完即返回 | 由 checkpoint 重放，按 key 幂等 |
| Elasticsearch Sink | Bulk API | 快照前 bulk | bulk 存在错误时抛异常 |
| HBase Sink | BufferedMutator | 快照前 flush | 异常时抛错，由 checkpoint 重放 |

说明：

- JDBC Source 每次轮询都会重新发出完整结果集，适合维表或配置表；建议单并行度读取后 broadcast。
- JDBC Sink 在重试期间保留当前批次数据，失败后重新建连并重放该批次。
- Redis 单机 Sink 使用 Pipeline 降低 RTT；集群 Sink 直接按 key 写入。
- Elasticsearch 建议提供稳定的 `idMapper`，重放时按同一文档 ID 覆盖，减少重复。
- HBase 以 row key 为幂等边界；同一 row key 的重放会覆盖同一列。
- 所有带缓冲的 Sink 都在 `snapshotState` 中 flush，避免 checkpoint 成功但数据仍在内存。

## 6. 示例流水线

### event-forwarder

```text
Kafka(String)
  -> parse + validate
  -> ForwardEvent
  -> Kafka(JSON) / JDBC / Redis
  -> 侧输出：非法 JSON / 缺少字段
```

### log-parser

```text
Kafka(String)
  -> parse
  -> level filter
  -> keyBy(traceId 或 logger+message)
  -> ValueState 去重（带 TTL）
  -> Kafka(JSON) / Redis / 控制台
```

### chain-aggregator

```text
Kafka(String)
  -> parse
  -> keyBy(chainId)
  -> MapState 记录已完成步骤
  -> 处理时间定时器
       -> 全部完成：主输出 COMPLETED
       -> 失败：主输出 FAILED
       -> 超时：侧输出 TIMEOUT
  -> Kafka(JSON) / Redis / 控制台
```

链状态和完成标记都设置了 TTL；完成后迟到的同 key 事件会被忽略，TTL 过期后同一 chainId 可以重新开始。

## 7. 扩展方式

### 新增作业

实现 `StreamJob`，在 `META-INF/services` 中注册，并提供对应的 `streamforge.properties`。参考 `event-forwarder`。

### 新增连接器

1. 提供不可变的 Builder，集中做参数校验。
2. Sink 继承 `RichSinkFunction` 并实现 `CheckpointedFunction`。
3. 所有 Mapper 接口继承 `Serializable`。
4. 在 `snapshotState` 中 flush。
5. 为 Builder 校验和纯函数逻辑编写单元测试；需要运行时验证时使用 Flink 的 operator test harness。

## 8. 测试策略

- 配置、解析、Builder 校验使用普通 JUnit 5 单元测试。
- 有状态算子和定时器使用 `KeyedOneInputStreamOperatorTestHarness`。
- JDBC Sink 使用内存 H2 验证批量写入，JDBC Source 使用 H2 验证单次快照读取。
- Kafka、Redis、Elasticsearch、HBase 的测试不依赖外部服务，只验证构建期校验和序列化逻辑；集成测试可通过 Testcontainers 另行扩展。

## 9. 非目标

- 不内置任何机构、业务线、表结构或内部接口。
- 不提供权限、多租户或元数据管理。
- 不替代 Flink SQL / Table API；本项目面向 DataStream API 的工程化封装。

## 10. 能力覆盖

| 能力 | 实现 |
| --- | --- |
| SPI 作业发现与启动 | `StreamJob`、`JobLauncher` |
| 分层配置、环境覆盖、CLI 覆盖 | `JobConfig` |
| 环境变量占位符与敏感值脱敏 | `JobConfig` |
| 并行度、checkpoint、重启策略 | `FlinkEnvironmentConfigurer` |
| Kafka SASL/SSL 参数 | `kafka.input.property.*` / `kafka.output.property.*` 透传 |
| JDBC 轮询源 | `JdbcPollingSource`、`JdbcSourceBuilder` |
| JDBC 批量 Sink | `JdbcBatchSink`、`JdbcSinkBuilder` |
| Redis 单机 / 集群 | `RedisSink`、`RedisClusterSink` |
| Elasticsearch / HBase Sink | `connector-elasticsearch`、`connector-hbase` |
| 日志解析、级别过滤、去重 | `log-parser` |
| 链式状态、处理时间定时器、侧输出 | `chain-aggregator` |
