# Lab 4: Key/Value Service on Raft 学习笔记

> **版本说明**：6.5840 的 Lab 4 是 `src/kvraft1`，包含 4A（RSM）、4B（KV Service）、4C（Snapshot）；`src/shardkv1` 是 Lab 5。本文只针对 `kvraft1`。

## 第一部分：这个 Lab 在做什么

### 1.1 一句话概括

在 Lab 3 的 Raft 之上实现一个**通用复制状态机（RSM）**，再用它实现一个线性一致的 Key/Value Server 和 Clerk；最后加上**日志快照**，让 Raft 日志可以截断、落后节点可以通过 `InstallSnapshot` 追上。

### 1.2 三个子任务

| 阶段 | 内容 | 代码位置 | 代表测试 |
|---|---|---|---|
| **4A** | RSM：`Submit`、Apply 循环、去重、Leader 切换、Shutdown | `src/kvraft1/rsm` | `TestBasic4A`、`TestLeaderFailure4A`、`TestShutdown4A` |
| **4B** | KV Service：`Get`/`Put`、Clerk 重试、线性一致性、分区、崩溃恢复（不做快照） | `src/kvraft1` | `TestBasic4B`、`TestOnePartition4B`、`TestPersist*4B` |
| **4C** | Snapshot：`maxraftstate`、`Snapshot`/`Restore`、`InstallSnapshot`、快照大小 | `src/kvraft1`、`src/kvraft1/rsm` | `TestSnapshotRPC4C`、`TestSnapshotSize4C`、`TestSnapshotRecover*4C` |

4A 是后面两个阶段的基础：`rsm.Submit` 写不对，4B/4C 会以各种“偶发不一致”的形式爆炸。

### 1.3 系统架构

```text
Clerk
  │ Get/Put
  ▼
KVServer（Get/Put handler）
  │ rsm.Submit(req)
  ▼
RSM ── rf.Start(op) ──► Raft 日志
  ▲                        │
  │      applyCh           │
  └──── Apply 循环 ◄───────┘
           │ DoOp(req)
           ▼
      KV map：key -> {value, version}
```

- **RSM** 是通用的：它只负责“把请求按 Raft 日志顺序 Apply 一次”，不关心请求是 KV、计数器还是别的。
- **KVServer** 实现 `StateMachine` 接口：`DoOp`、`Snapshot`、`Restore`。
- **Clerk** 负责找 Leader、重试、处理 `ErrWrongLeader` / `ErrMaybe`。
- **Raft** 由 Lab 3 提供；4C 还会用到 Raft 的 `Snapshot` 和 `InstallSnapshot`。

### 1.4 为什么需要 RSM

如果每个应用都直接操作 Raft 的 `Start` 和 `applyCh`，会反复处理这些问题：

- 怎么知道某个 index 被 Apply 了、返回什么结果？
- Leader 在 `Start` 之后变了，等待的请求怎么办？
- 同一条命令会不会被 Apply 两次？
- 快照应该包含哪些状态？

RSM 把这些封装起来，对外只暴露：

```go
Submit(req any) (rpc.Err, any)
```

应用只需要实现 `DoOp` / `Snapshot` / `Restore`。

### 1.5 核心难点

1. **Submit 的等待与 Leader 变化**：`Start` 成功后可能迟迟不 Apply；Leader 可能下台；server 可能被 Kill。`Submit` 必须能返回，不能永久阻塞。
2. **Exactly-once**：同一条命令不能执行两次；去重 ID 必须跨重启也不冲突。
3. **线性一致性**：`Get` 也必须走 Raft，不能本地直接读。
4. **快照**：快照要包含业务状态、去重表和 lastApplied；快照不能太大。
5. **Clerk 重试**：`Put` 的 `ErrVersion` / `ErrMaybe` 语义要和 Lab 2 一致。

---

## 第二部分：涉及的文件与测试

### 2.1 文件清单

| 文件 | 是否修改 | 职责 |
|---|---|---|
| `src/kvraft1/rsm/rsm.go` | 修改 | RSM 核心：`Op`、`Submit`、Apply 循环、去重、快照触发 |
| `src/kvraft1/server.go` | 修改 | `KVServer`：`DoOp`、`Get`/`Put` handler、`Snapshot`/`Restore`、`StartKVServer` |
| `src/kvraft1/client.go` | 修改 | `Clerk`：找 Leader、重试、`ErrMaybe` |
| `src/kvraft1/rsm/server.go` | 不改 | 4A 用的测试状态机（`Inc`/`Null`），实现 `DoOp`/`Snapshot`/`Restore` |
| `src/kvraft1/rsm/proxy.go` | 不改 | 4A 测试的 RPC 代理 |
| `src/kvraft1/rsm/rsm_test.go` | 不改 | 4A/4C 的 RSM 测试 |
| `src/kvraft1/test.go` / `kvraft_test.go` | 不改 | 4B/4C 的 KV 测试 |
| `src/main/rsm1d.go` | 不改 | 4A 测试用的 daemon |
| `src/main/kvraft1d.go` | 不改 | 4B/4C 测试用的 daemon |
| `src/raft1` | 依赖 | Lab 3 的 Raft |
| `src/kvsrv1/rpc` | 依赖 | `GetArgs`/`PutArgs`/`Err` 定义 |
| `src/kvtest1` | 不改 | 客户端测试工具、Porcupine 线性一致性检查 |

### 2.2 测试命令

```bash
cd ~/6.5840/src

make rsm1                    # 编译 rsm1d，跑 4A/4C 的 RSM 测试
make kvraft1                 # 编译 kvraft1d，跑 4B/4C 的 KV 测试

make rsm1 RUN="-run 4A"      # 只跑 4A
make kvraft1 RUN="-run 4B"   # 只跑 4B
make kvraft1 RUN="-run 4C"   # 只跑 4C
```

只编译不跑：

```bash
cd ~/6.5840/src
make rsm1-build
make kvraft1-build
```

也可以进目录直接跑单个测试（前提是 daemon 已编译）：

```bash
cd ~/6.5840/src/kvraft1/rsm
go test -run 4A -v

cd ~/6.5840/src/kvraft1
go test -run TestBasic4B -v
```

注意：

- 4A 测试会启动 `src/main/rsm1d`；4B/4C 会启动 `src/main/kvraft1d`。直接 `go test` 不编译会找不到 daemon。
- 4C 测试包含大量重启、分区、快照，耗时更长；`-race` 必须带。
- 先跑 4A，再跑 4B，最后 4C。

### 2.3 测试在检查什么

| 阶段 | 测试 | 检查内容 |
|---|---|---|
| 4A | `TestBasic4A` | 10 次 `Inc`，每个副本的计数器正确 |
| 4A | `TestConcurrent4A` | 50 个并发 `Submit`，最终计数正确 |
| 4A | `TestLeaderFailure4A` | 断开 Leader，换 Leader 后继续提交 |
| 4A | `TestLeaderPartition4A` | 少数派 Leader 的 `Submit` 不能提交；恢复后能返回 |
| 4A | `TestRestartReplay4A` | 全部重启后，Raft 重放日志，计数器不重复/不丢 |
| 4A | `TestShutdown4A` | `Kill` 关闭 applyCh 后，等待中的 `Submit` 必须返回 |
| 4A | `TestRestartSubmit4A` | 重启前后的请求 ID 不能互相混淆 |
| 4B | `TestBasic4B` / `TestConcurrent4B` | 单/多客户端 Get/Put；线性一致性 |
| 4B | `TestUnreliable4B` | 丢包网络下仍线性一致 |
| 4B | `TestOnePartition4B` | 少数派不能完成 Put/Get；恢复后完成 |
| 4B | `TestManyPartitions*4B` | 反复分区 + 多客户端 |
| 4B | `TestPersist*4B` | 全部重启后，已提交的 KV 状态不丢 |
| 4B | `TestSpeed4B` | 吞吐：平均至少 3 ops / 100ms |
| 4C | `TestSnapshotRPC4C` | 落后节点通过 `InstallSnapshot` 追上；日志被截断 |
| 4C | `TestSnapshotSize4C` | 快照不能太大（≤ 500 bytes） |
| 4C | `rsm.TestSnapshot4C` | 快照后重启，计数器正确恢复 |
| 4C | `TestSnapshotRecover*4C` | 快照 + 重启/丢包/分区后恢复 |
| 4C | `TestSpeed4C` | 开快照后吞吐仍然达标 |

### 2.4 推荐开发顺序

1. **4A**：先实现 `Op`、`Submit`、Apply 循环、去重；跑通 `make rsm1 RUN="-run 4A"`。
2. **4B**：实现 `KVServer.DoOp` / `Get` / `Put` 和 `Clerk`；`maxraftstate = -1`，不碰快照；跑通 4B。
3. **4C**：实现 `Snapshot` / `Restore`、RSM 快照触发、`ApplyMsg.SnapshotValid`；跑通 4C。
4. **全套**：`make rsm1` + `make kvraft1`，带 `-race`。

不要先写 4B 再回头补 4A 的 `Submit` 语义；4B 的偶发失败很难定位。

---

## 第三部分：核心设计

### 3.1 RSM 的接口

`src/kvraft1/rsm/rsm.go`：

```go
type StateMachine interface {
    DoOp(req any) any
    Snapshot() []byte
    Restore(data []byte)
}
```

`RSM` 内部持有：

- `rf raftapi.Raft`：底层 Raft；
- `applyCh chan raftapi.ApplyMsg`：Raft 的 Apply 通道；
- `sm StateMachine`：业务状态机；
- `maxraftstate`：快照阈值，`-1` 表示不 snapshot；
- 你自己的：`lastApplied`、去重表、等待中的 Submit 等。

`Op` 需要由你定义，字段必须导出（gob 编码）：

```go
type Op struct {
    Me  int   // 提交者/session 标识
    Id  int   // 唯一的请求编号
    Req any   // 请求本身（GetArgs/PutArgs/Inc/Null...）
}
```

### 3.2 Submit：提交并等待 Apply

`Submit(req)` 的职责：

1. 生成唯一 `(Me, Id)`；
2. 构造 `Op{Me, Id, Req}`，调用 `rf.Start(op)`；
3. 如果当前不是 Leader，返回 `ErrWrongLeader`；
4. 等待这个 index 被 Apply，拿到 `DoOp` 的返回值；
5. 如果等待期间 term 变了 / 自己不再是 Leader，返回 `ErrWrongLeader`；
6. 如果 `applyCh` 被关闭（server 被 Kill），必须返回，不能永久阻塞。

几个关键点：

- **不要在持锁时等待**。用 `map[index]chan reply` 或 `sync.Cond`，Apply 循环收到结果后通知等待者。
- **不要无限等待**：`TestLeaderPartition4A` 中少数派 Leader 的 `Submit` 可能长时间不提交；恢复/term 变化后必须返回。`TestShutdown4A` 要求 `Kill` 后立即返回。
- **请求 ID 必须跨重启唯一**：如果每次重启 `Id` 都从 0 开始，旧日志里的 `(Me, Id)` 可能和新请求撞车，`TestRestartSubmit4A` 会失败。可以用随机 session id，或把 term/启动序号编进 ID。

### 3.3 Apply：顺序执行与去重

Apply 循环是**单 goroutine**，按 Raft 给的顺序处理：

```text
for m := range applyCh:
    if m.SnapshotValid:
        sm.Restore(m.Snapshot)
        恢复 lastApplied / 去重表
        continue

    if m.CommandValid:
        op := m.Command.(Op)
        if op 是重复请求:
            reply = 缓存的 reply
        else:
            reply = sm.DoOp(op.Req)
            缓存 reply
        lastApplied = m.CommandIndex
        通知等待该 index 的 Submit
        如果 maxraftstate > 0 且 raft state 太大:
            生成快照（业务状态 + 去重表 + lastApplied）
            rf.Snapshot(m.CommandIndex, data)
```

要点：

- **Apply 必须按 index 顺序**，不能并发 `DoOp`，否则副本状态可能不一致。
- **去重表**：重复的 `(Me, Id)` 不能再执行一次 `DoOp`，直接返回缓存结果。
- **快照触发**：`maxraftstate > 0` 且 `rf.PersistBytes()` 超过阈值时做快照；`maxraftstate == -1` 时绝不做快照（4B 会检查 `SnapshotSize() == 0`）。
- **ApplyCh 关闭**：`for range` 结束后，所有等待中的 `Submit` 都要被唤醒并返回。

### 3.4 KV 状态机

`KVServer` 实现 `StateMachine`：

```text
KVServer
  ├── me int
  ├── rsm *rsm.RSM
  └── kv map[string]entry   // entry = {value, version}
```

- `DoOp(req)`：
  - `rpc.GetArgs` → `rpc.GetReply`：key 不存在返回 `ErrNoKey`；
  - `rpc.PutArgs` → `rpc.PutReply`：按 Lab 2 的 version 规则做条件写入；
- `Get` / `Put` handler：调用 `kv.rsm.Submit(&args)`；如果是 `ErrWrongLeader` 就返回给 Clerk；否则把 `any` 转成对应 Reply。
- **不要在 handler 里直接读 map**：`Get` 也必须是 Raft 日志的一部分，否则可能读到旧值，破坏线性一致性。
- `Snapshot` / `Restore`：序列化/反序列化 `kv` map；`StartKVServer` 里 `labgob.Register(rsm.Op{})`、`rpc.PutArgs{}`、`rpc.GetArgs{}`。

### 3.5 Clerk：找 Leader 与重试

`Clerk` 持有 `servers` 和 `leader` 索引。

`Get`：

- 循环：先试 `leader`，失败后轮询所有 server；
- RPC 失败或 `ErrWrongLeader` → 换下一个 server；
- `OK` / `ErrNoKey` → 返回；其他错误继续重试。

`Put`：

- 同样的 Leader 轮询；
- 如果**第一次** RPC 返回 `ErrVersion`：返回 `ErrVersion`（肯定没执行）；
- 如果**重试时**返回 `ErrVersion`：返回 `ErrMaybe`（可能执行了）；
- `OK` → 返回 OK；`ErrNoKey` 按语义返回。

`ErrMaybe` 是 Lab 2 的语义，不要在 `Clerk` 里把它吞掉或再发一次新 version 的 Put。

### 3.6 快照（4C）

- `maxraftstate` 是 Raft 状态（日志）大小的阈值；超过后 RSM 生成快照，调用 `rf.Snapshot(index, data)`。
- 快照数据必须包含：
  - `StateMachine` 的业务状态（KV map）；
  - RSM 的去重表和 `lastApplied`；
  - 否则重启后可能重复 Apply 或状态不一致。
- Raft 的 `ApplyMsg` 可能带 `SnapshotValid`：说明落后节点收到了 `InstallSnapshot`；RSM 要 `sm.Restore` 并恢复 `lastApplied` / 去重表。
- **快照大小**：`TestSnapshotSize4C` 限制 ≤ 500 bytes；不要把每个历史请求的回复都存进去，去重表要紧凑。
- 4B 的 `maxraftstate = -1`：不能产生任何 snapshot；4C 的 `maxraftstate = 1000`：日志应被截断到 8× 阈值以内。

### 3.7 核心不变量

1. 所有 KV 状态变化都经过 Raft；`Get` 也不能本地直接读。
2. Apply 按 index 顺序、单线程执行 `DoOp`。
3. `Submit` 在 Leader 变化 / server Kill 时必须返回，不能永久阻塞。
4. 去重 ID 跨重启唯一；重复 Op 不重复执行。
5. 快照包含业务状态 + 去重表 + lastApplied；`maxraftstate = -1` 时不快照。
6. Clerk 正确处理 `ErrWrongLeader`、RPC 失败、`ErrVersion` / `ErrMaybe`。
7. 4A 通过后再做 4B；4B 通过后再做 4C。

---

## 第四部分：常见坑与自检

### 4.1 常见坑

| 症状 | 原因 | 修法 |
|---|---|---|
| 4A 卡住/超时 | `Submit` 在 Leader 变化或 Kill 后一直等 | 监听 term 变化和 applyCh 关闭；等待可取消 |
| 重复 `Inc` / 计数偏大 | Apply 没有去重，或重启后 ID 冲突 | `(Me,Id)` 去重；ID 跨重启唯一 |
| 副本计数不一致 | Apply 并发执行 `DoOp` | 单 goroutine 按顺序 Apply |
| 4B 读到旧值 | `Get` 直接读本地 map | `Get` 也走 `rsm.Submit` |
| 4B 偶发失败 | `Clerk` 没换 Leader/没重试 | 轮询 servers；处理 `ErrWrongLeader` |
| `ErrMaybe` 处理错 | 把重试时的 `ErrVersion` 当失败/成功 | 第一次 ErrVersion → ErrVersion；重试 → ErrMaybe |
| 4C 重启后状态错 | 快照漏了 `lastApplied`/去重表 | 快照包含业务状态 + RSM 元数据 |
| 4C 日志不截断 | 没在阈值后 `rf.Snapshot` | 检查 `maxraftstate` 和 `PersistBytes` |
| `SnapshotSize4C` 太大 | 去重表存了所有历史请求 | 只保留必要的最新状态 |
| 4B 出现 snapshot | `maxraftstate=-1` 仍调用 `rf.Snapshot` | `-1` 时禁用快照 |
| `labgob` 报错 | `Op`/Args 字段未导出或未 Register | 字段大写；`labgob.Register` |
| `go test` 找不到 daemon | 没编译 `rsm1d`/`kvraft1d` | `make rsm1` / `make kvraft1` |

### 4.2 调试建议

```bash
cd ~/6.5840/src
make rsm1 RUN="-run 4A"
make kvraft1 RUN="-run 4B"
make kvraft1 RUN="-run TestSnapshotSize4C"
```

- 先确认 `Submit` 在 `TestShutdown4A`、`TestLeaderPartition4A` 下能返回；
- 看 Apply 的 index 是否连续；
- 看去重表是否在快照后还被正确恢复；
- 4C 先看 `RaftSize()` 和 `SnapshotSize()`，再看功能测试；
- 所有测试带 `-race`。

### 4.3 提交前自检

- [ ] 4A：`Submit` 在 Leader 变化、Kill、分区恢复后都能返回
- [ ] 4A：Apply 单线程有序；`(Me,Id)` 去重；ID 跨重启唯一
- [ ] 4B：`Get`/`Put` 都走 Raft；Clerk 正确换 Leader、处理 `ErrMaybe`
- [ ] 4B：`maxraftstate=-1` 时没有快照
- [ ] 4C：快照包含业务状态 + 去重表 + lastApplied；能处理 `SnapshotValid`
- [ ] 4C：日志被截断；快照大小合理
- [ ] 4A/4B/4C 全部通过，带 `-race`
- [ ] `make rsm1` 和 `make kvraft1` 都通过
