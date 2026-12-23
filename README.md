# 三表 Q4 扩展

查询固定客户市场分段 BUILDING。Customer 资格变化按客户键传播至 Orders；Orders 为每个客户保存日期合格订单的索引，并按订单键向原 Lineitem 根算子传播状态。原 COUNT DISTINCT 聚合继续负责去重。同一订单身份的客户外键固定，代码会拒绝改绑；删除按身份恢复原路由。客户和订单删除不级联删除输入明细，允许资格恢复。每个身份的更新必须按输入顺序到达。

在 Java 8 / Flink 1.11.2 的项目目录运行以下命令，每次使用新的输出目录：

```sh
mkdir -p data
python3 scripts/q4_three_table_cases.py data/customer-smoke-new
mvn package
for p in 1 2 4; do
  mvn exec:java -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableValidation \
    -Dexec.args="data/customer-smoke-new data/customer-results-p$p $p" || exit
done
```

五个客户更新前缀各自用独立的 Flink 作业回放；比较流完成后的完整聚合快照。测试包含一个有两条合格明细的订单、同客户下另一笔合格订单、日期边界、无合格明细，以及另一客户的对照订单。SQLite 端已执行并断言通过。Flink 端已在 Java 8 / Flink 1.11.2 容器中编译运行，并行度 1、2、4 下共 15 个前缀快照全部与 SQLite 一致。独立作业的输入交错可能不同，测试不比较跨键的瞬时输出顺序。

## SF 0.1 随机十点

用同一版本 dbgen 补生成 SF 0.1 的 Customer 表（`-s 0.1 -T c`）。已有的 Orders、Lineitem 原样复用。以下命令从项目目录运行：

```sh
python3 scripts/q4_three_table_sf.py data/tpch-sf01 data/tpch-customer-sf01/customer.tbl data/three-table-sf01-new
mvn package
for p in 1 2 4; do
  MAVEN_OPTS=-Xmx3g mvn exec:java -Dexec.cleanupDaemonThreads=false \
    -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableValidation \
    -Dexec.args="data/three-table-sf01-new data/three-table-results-p$p $p" || exit
done
```

生成器用种子 20261115 从 600 个位置随机抽十点，另比较第 0 点。每张表 200 条插入/替换或删除；候选身份偏向初始合格订单和明细，让测试有机会触发增量传播，并非 TPC-H 官方刷新流。Flink 对每个位置独立加载初始数据及该更新前缀，保留各输入内部的更新顺序，比较流完成后各优先级的计数。本实验验证正确性，不测吞吐量。

正式结果：SF 0.1 有 15,000 个客户、150,000 笔订单、600,572 条明细；初始 BUILDING 合格订单 1,073 笔。随机十点为 26、48、98、166、182、197、309、361、464、488。加上第 0 点，并行度 1、2、4 的 33 个快照均匹配 SQLite；导出原始 Flink 变更日志后再次逐份重建验证。

## SF 0.1 单机加核实验

```sh
python3 scripts/q4_three_table_sf.py data/tpch-sf01 data/tpch-customer-sf01/customer.tbl data/three-table-cpu-input-new 30000 300000
mvn package
MAVEN_OPTS=-Xmx3g mvn exec:java -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
  -Dexec.args="data/three-table-cpu-input-new data/three-table-cpu-new 5"
```

每个配置重复五次，每轮使用新 Flink 作业。三路源单线程，接收端单线程，关系与聚合算子并行度与逻辑 CPU 数一致。控制器用 Linux taskset 限制 JVM 线程，运行后复核五类算子的线程亲和性并恢复 JVM 原绑定。阶段标记沿全部数据通道传播；收到全部标记才视为阶段处理完毕。只计预热后从开始发送到正式阶段标记全部抵达接收端的时间，包含传输与接收处理开销。计时不含初始加载、预热、末端 SQL 校验和落盘。三阶段结果分别与 SQLite 对照，每阶段核对各源输入数。吞吐量分母为所有输入更新，包括不改变结果的更新。这里只测固定 SF 0.1 和自定义回放负载；不能据此直接比较此前不同更新组合的两表吞吐量。

## SF 0.1 与 SF 1 对照

当前版 CPU 框架会在阶段 0 从 TSV 流式加载初始数据，阶段 1/2 从内存回放预先解析的更新。两种 SF 使用同一框架、每轮 30,000 条预热及 300,000 条正式更新，每阶段三张表各占三分之一。更新使用同一生成规则和种子；由于键空间和合格订单集合不同，两个规模不会回放完全相同的键或记录。每轮额外记录从提交 Flink 作业至返回的墙钟时间（`job_wall_ns`）。

SF 1 先用 dbgen 的 `-s 1 -T o` 和 `-s 1 -T c` 生成三张表，再运行：

```sh
python3 scripts/q4_three_table_sf.py data/tpch-sf1 data/tpch-sf1/customer.tbl data/sf1-cpu-input-new 30000 300000 1
MAVEN_OPTS=-Xmx3g mvn exec:java -Dexec.cleanupDaemonThreads=false \
  -Dexec.mainClass=org.hkust.mycquirrel.Q4ThreeTableCpuExperiment \
  -Dexec.args="data/sf1-cpu-input-new data/sf1-cpu-results-new 5"
```

使用同一进程控制器参数分别重跑 SF 0.1，以对照新框架；单 CPU 试跑与旧框架的 SF 0.1 结果单独保留。

长批次对照将生成器的最后两个数量参数设为 `30000 3000000`，两个规模都用 `MAVEN_OPTS=-Xmx4g`。每个规模的试跑和正式结果分目录，正式报告仅使用五轮正式数据。原 30 万条实验为 3 GiB JVM 堆；横向比较两个长批次配置时堆大小一致，长短批次间则存在这个运行环境差别。导出结果后使用 `summarize_three_table_cpu.py` 独立复查阶段快照、线程亲和性和吞吐量计算。

300 万条正式更新对照结果：SF 0.1 的 1、2、4 逻辑 CPU 中位吞吐量为 26.89、51.56、90.26 万次/秒；SF 1 为 24.13、33.76、78.38 万次/秒。四 CPU 对单 CPU 分别为 3.36 倍和 3.25 倍。两组的 90 份阶段快照均与 SQLite 一致，350 份算子线程记录均符合相应 CPU 绑定。
