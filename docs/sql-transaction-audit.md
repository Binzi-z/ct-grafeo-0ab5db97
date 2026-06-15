# Grafeo SQL 执行与事务全链路说明（面向使用者的代码级审计）

> 本文档基于 grafeo 0.5.42 源码，从 SQL 语句入口到执行完成、事务快照、提交/回滚、结果流释放，以及 Python / Node.js / Go / C / C# / Dart 各语言封装层对这些行为的透传方式，做一次完整的串联说明。最后附有对"看起来已提交""看起来读到最新数据"等常见误判场景的审计结论，以及现有测试覆盖分析。

---

## 目录

1. [SQL 执行管线：从字符串到结果集](#1-sql-执行管线从字符串到结果集)
2. [事务快照：什么时候"看到什么"](#2-事务快照什么时候看到什么)
3. [提交与回滚](#3-提交与回滚)
4. [结果流（Streaming）与资源释放](#4-结果流streaming与资源释放)
5. [语言封装层的透传方式](#5-语言封装层的透传方式)
6. [容易让人误判的场景审计](#6-容易让人误判的场景审计)
7. [异常路径与悬空状态审计](#7-异常路径与悬空状态审计)
8. [测试覆盖分析](#8-测试覆盖分析)

---

## 1. SQL 执行管线：从字符串到结果集

### 1.1 入口层：GrafeoDB → Session

SQL 语句有两个入口路径：

| 调用方式 | 代码位置 | Session 生命周期 |
|----------|----------|-----------------|
| `db.execute_sql(query)` | `database/query.rs:182` | **一次性 Session**：`with_session()` 创建临时 Session，执行完毕立即 drop |
| `session.execute_sql(query)` | `session/mod.rs:3585` | **用户持有 Session**：调用方自己管理 Session 生命周期 |

**关键差异**：`GrafeoDB::execute_sql()` 内部调用 `self.with_session(|s| s.execute_sql(query))`，每次调用创建一个新 Session。这意味着：

- 如果 `auto_commit = true`（默认值），且查询含 mutation，会自动包裹 begin → execute → commit。
- Session 在 `with_session` 返回时 drop，当前 graph/schema 上下文会被同步回 `GrafeoDB`（`database/query.rs:19-21`）。
- 但**事务状态不会跨调用保留**——一次性 Session 的事务在 Session drop 时就消失了。

### 1.2 SQL/PGQ 执行管线

```
SQL 字符串
  ↓ sql_pgq::translate()          ← 词法分析 + 语法分析 → AST → LogicalPlan
  ↓                               (crates/grafeo-adapters/src/query/sql_pgq/)
  ↓ Binder::bind()                ← 语义校验：标签存在性、类型检查
  ↓ Optimizer::optimize()         ← 代价优化 + DPccp 连接排序
  ↓ Planner::plan()               ← LogicalPlan → 物理算子树
  ↓ Executor::execute()           ← 拉取 DataChunk，收集到 QueryResult
  ↓
QueryResult { columns, rows, column_types }
```

详细步骤（`session/mod.rs:3585-3654`）：

1. **解析翻译**：`sql_pgq::translate(query)` 将 SQL:2023 `GRAPH_TABLE` 语法转为 `LogicalPlan`。DDL（`CREATE PROPERTY GRAPH`）直接短路返回，不走查询管线。

2. **计划缓存查询**：以 `(query_text, SqlPgq, graph_name)` 为 key 查询 `QueryCache`。命中则跳过 bind + optimize。

3. **绑定 + 优化**：未命中缓存时，`Binder` 做语义校验，`Optimizer` 做代价优化。

4. **权限检查**：如果 `optimized_plan.root.has_mutations()` 为 true，检查 `Write` 权限。

5. **auto-commit 包裹**：`with_auto_commit(has_mutations, || { ... })` 决定是否隐式开启事务。

6. **物理计划生成**：`Planner::plan()` 用当前事务上下文 `(viewing_epoch, transaction_id)` 生成物理算子树。物理计划**不缓存**，因为它依赖事务状态。

7. **执行**：`Executor::execute()` 循环调用 `operator.next()` 拉取 `DataChunk`（每 chunk 最多 2048 行），逐行收集到 `QueryResult`。每个 chunk 之间检查 deadline 超时。

### 1.3 一次查询中的事务上下文获取

`get_transaction_context()`（`session/mod.rs:4714-4731`）决定物理计划用哪个 epoch 做可见性判断：

```rust
fn get_transaction_context(&self) -> (EpochId, Option<TransactionId>) {
    // 优先级 1：time-travel override
    if let Some(epoch) = *self.viewing_epoch_override.lock() {
        return (epoch, None);
    }
    // 优先级 2：显式事务的 start_epoch
    if let Some(tx_id) = *self.current_transaction.lock() {
        let epoch = self.transaction_manager.start_epoch(tx_id)
            .unwrap_or_else(|| self.transaction_manager.current_epoch());
        return (epoch, Some(tx_id));
    }
    // 优先级 3：当前全局 epoch（auto-commit 或纯读）
    (self.transaction_manager.current_epoch(), None)
}
```

**使用者需知**：没有显式事务时，每次 `execute_sql` 都用"当前全局 epoch"。如果在两次查询之间有其他事务提交了，第二次查询就能看到新数据。这符合 Read Committed 语义，但**不保证可重复读**。

---

## 2. 事务快照：什么时候"看到什么"

### 2.1 MVCC 核心机制

Grafeo 使用 **epoch-based MVCC**，核心类型定义在 `grafeo-common/src/mvcc.rs`：

```rust
pub struct VersionInfo {
    pub created_epoch: EpochId,       // 创建时的 epoch
    pub deleted_epoch: Option<EpochId>, // 删除时的 epoch（None = 未删除）
    pub created_by: TransactionId,     // 创建者事务 ID
    pub deleted_by: Option<TransactionId>, // 删除者事务 ID
}
```

每个实体（node/edge）有一个 `VersionChain<T>`，按 newest-first 排列。可见性判断有两个函数：

| 函数 | 用途 | 调用场景 |
|------|------|---------|
| `is_visible_at(epoch)` | 纯快照检查：`created_epoch ≤ viewing_epoch` 且未在 viewing_epoch 之前删除 | GC、epoch-scoped scan、time-travel |
| `is_visible_to(epoch, tx)` | "读自己的写"：先检查自己是否删除了它，再看是否是自己创建的，最后 fallback 到 `is_visible_at` | 活跃事务内的所有读操作 |

### 2.2 PENDING epoch：未提交写作的防火墙

活跃事务创建的新版本使用 `EpochId::PENDING`（= `u64::MAX`）作为 `created_epoch`。

- **对外部读者**：`u64::MAX > 任何真实 epoch`，所以 `is_visible_at()` 必然返回 false → 脏读被阻止。
- **对写入者自己**：`is_visible_to()` 看到 `created_by == viewing_tx`，直接返回 true → 读自己的写。

**提交时**：`commit_inner()`（`session/mod.rs:4048-4051`）遍历所有 touched graphs，调用 `store.finalize_version_epochs(transaction_id, commit_epoch)` 把 PENDING 替换为真实 commit epoch。

**回滚时**：`rollback_inner()`（`session/mod.rs:4205-4208`）调用 `store.discard_uncommitted_versions(transaction_id)` 直接丢弃 PENDING 版本。

### 2.3 快照隔离的三个级别

| 级别 | 默认 | 防止的异常 | 实现方式 |
|------|------|-----------|---------|
| `ReadCommitted` | 否 | 脏读 | 只跟踪 write set |
| `SnapshotIsolation` | **是** | + 不可重复读、幻读 | write set + snapshot 版本化 |
| `Serializable` | 否 | + 写倾斜 (write skew) | write set + read set + SSI 验证 |

**使用者需知**：默认 SnapshotIsolation **不防止写倾斜**。如果你的业务有跨实体约束（如 `A + B ≥ 0`），需要用 `Serializable` 级别或在应用层做校验。

---

## 3. 提交与回滚

### 3.1 提交流程 (`commit_inner`，session/mod.rs:3967-4146)

```
check_no_active_streams("commit")     ← 如果有未关闭的 ResultStream，拒绝提交
  ↓
nested transaction?                   ← 嵌套事务：释放 auto-savepoint
  ↓
take current_transaction              ← 原子地取出 TransactionId
  ↓
TransactionManager::commit()          ← 冲突检测 + epoch 推进
  ↓ (成功)                             ↓ (失败)
finalize_version_epochs()             rollback_transaction_properties()
commit_transaction_properties()       丢弃 CDC 缓冲
flush CDC events                      清理 savepoints/touched_graphs
log WAL (TransactionCommit + EpochAdvance)
sync_epoch()
auto-GC (每 gc_interval 次提交触发)
```

**冲突检测**发生在 `TransactionManager::commit()`（`transaction/manager.rs:264-355`）：

1. **Write-Write 冲突**：遍历 `committed_epochs`，找到在"我方 start_epoch 之后"提交的交易，检查它们的 write_set 是否与我方 write_set 有交集。有则拒绝。
2. **SSI 验证（仅 Serializable）**：额外检查 read-write 冲突——如果某个在我方 start_epoch 之后提交的交易写了我方读过的实体，拒绝提交。

**epoch 推进**是原子的：`fetch_add(1, Ordering::SeqCst)`，保证全局单调递增。

### 3.2 回滚流程 (`rollback_inner`，session/mod.rs:4178-4252)

```
check_no_active_streams("rollback")
  ↓
nested transaction?                   ← 嵌套事务：回滚到 auto-savepoint
  ↓
take current_transaction
  ↓
discard_uncommitted_versions()        ← 对所有 touched graphs
rollback_rdf_transaction()            ← RDF 存储清理
clear CDC pending events
clear savepoints + touched_graphs
TransactionManager::abort()
log WAL (TransactionAbort)
```

### 3.3 Auto-Commit 机制

`with_auto_commit()`（`session/mod.rs:4522-4541`）的逻辑：

```rust
fn needs_auto_commit(&self, has_mutations: bool) -> bool {
    self.auto_commit              // 默认 true
    && has_mutations              // 查询包含 INSERT/CREATE/DELETE/...
    && self.current_transaction.lock().is_none()  // 没有显式事务
}
```

满足条件时，自动执行 `begin → body → commit`，出错则 `rollback`。

**使用者需知**：

- `auto_commit` 默认开启。如果你用 `db.execute_sql("INSERT ...")`，每次调用是一个独立的隐式事务。
- 如果你在显式事务中执行 mutation，auto-commit 不会再次包裹（`current_transaction.is_some()` → `needs_auto_commit = false`）。
- **纯读查询不触发 auto-commit**，它们直接用当前 epoch 读取，不开启事务。

### 3.4 跨图原子性

`touched_graphs`（`session/mod.rs:199-201`）记录了事务期间接触过的所有 graph（包括 `USE GRAPH` 切换的）。提交和回滚都遍历 `touched_graphs`，保证跨图操作的原子性。

---

## 4. 结果流（Streaming）与资源释放

### 4.1 两种 Stream 类型

| 类型 | 定义 | 生命周期绑定 | 用途 |
|------|------|------------|------|
| `ResultStream<'session>` | `stream.rs:57` | 绑定 Session 生命周期 | Rust 嵌入式使用 |
| `OwnedResultStream` | `stream.rs:211` | `'static`，不绑生命周期 | FFI 绑定层 (Python/Node/WASM) |

### 4.2 StreamGuard：防止 commit/rollback 与流竞争

```rust
pub(crate) struct StreamGuard<'s> {
    counter: &'s AtomicUsize,  // 指向 Session::active_streams
}

impl Drop for StreamGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}
```

- 创建 `ResultStream` 时 `active_streams += 1`
- Drop 时 `active_streams -= 1`
- `commit()` 和 `rollback()` 都检查 `active_streams > 0`，如果有未关闭的流则**拒绝操作**

### 4.3 OwnedResultStream 的关键差异

`OwnedResultStream` **没有 StreamGuard**。它在 `GrafeoDB::execute_streaming()` 中创建时：

```rust
pub fn execute_streaming(&self, query: &str) -> Result<OwnedResultStream> {
    let session = self.session();                    // 创建临时 Session
    let (source, columns, deadline) = session.build_streaming_plan(query)?;
    *self.current_graph.write() = session.current_graph();
    *self.current_schema.write() = session.current_schema();
    Ok(OwnedResultStream::new(source, columns, deadline))
    // session 在这里 drop 了！
}
```

**使用者需知**：

- `OwnedResultStream` 持有的是物理算子树的 `Box<dyn Operator>`，算子通过 `Arc<dyn GraphStoreSearch>` 引用底层存储，所以 Session drop 后算子仍然可以拉取数据。
- 但**没有 StreamGuard 意味着没有 active_streams 计数**。如果你在 Session 级别使用 `OwnedResultStream`（不是通过 `GrafeoDB::execute_streaming`），commit/rollback 不会检查是否有流还在使用中。
- Streaming **只支持纯读查询**：mutation、EXPLAIN、ORDER BY、aggregate、DISTINCT 都被 `build_streaming_plan` 拒绝。

### 4.4 资源释放时序

| 操作 | 释放了什么 |
|------|-----------|
| Drop `ResultStream` | StreamGuard drop → `active_streams -= 1`；算子树 drop |
| Drop `OwnedResultStream` | 算子树 drop（无计数器） |
| `stream.collect()` | 消耗 stream（move semantics），拉完所有 chunk 后 drop |
| `stream.into_row_iter()` | stream 被消费，转为 `RowIterator`；RowIterator drop 时释放 |

---

## 5. 语言封装层的透传方式

### 5.1 架构总览

```
┌─────────────────────────────────────────────────────┐
│  Python (PyO3 直连) │ Node.js (napi-rs 直连) │ WASM  │  ← 直接调用 Rust
├─────────────────────────────────────────────────────┤
│                    C FFI 层                          │  ← extern "C" ABI
├──────────┬──────────┬───────────┬───────────────────┤
│   Go     │   C#     │   Dart    │    (其他 C ABI)   │  ← 通过 C FFI
│  (CGO)   │(P/Invoke)│(dart:ffi) │                   │
└──────────┴──────────┴───────────┴───────────────────┘
```

### 5.2 一次性执行 vs 显式事务

**一次性执行**（所有语言都支持）：

```python
# Python
result = db.execute_sql("SELECT * FROM GRAPH_TABLE (...)")
```

透传路径：`PyGrafeoDB::execute_sql()` → `GrafeoDB::execute_sql()` → `with_session(|s| s.execute_sql())` → auto-commit 包裹。

**显式事务**：

| 语言 | API | 事务载体 |
|------|-----|---------|
| Python | `with db.begin_transaction() as tx: tx.execute_sql(...)` | `PyTransaction` 持有一个 `Session` |
| Node.js | `using tx = db.beginTransaction(); await tx.executeSql(...)` | `Transaction` 持有 `Arc<RwLock<GrafeoDB>>` + `Mutex<Option<Session>>` |
| Go | `tx, _ := db.BeginTransaction(); tx.Execute(...)` | `Transaction` 持有 C FFI 的 `GrafeoTransaction` 指针 |
| C | `grafeo_begin_transaction()` → `grafeo_transaction_execute()` → `grafeo_commit()` | `GrafeoTransaction` 持有 `Mutex<Option<Session>>` |
| C# | `using var tx = db.BeginTransaction(); tx.ExecuteSql(...)` | `Transaction` 通过 P/Invoke 调 C FFI |
| Dart | `final tx = db.beginTransaction(); tx.executeSql(...)` | `Transaction` 通过 dart:ffi 调 C FFI |

### 5.3 各层的透传细节

#### Python (`crates/bindings/python/src/database.rs`)

```
PyGrafeoDB::execute_sql(query)
  → db.inner.read().execute_language(query, "sql", None)
    → GrafeoDB::execute_language()
      → with_session(|s| s.execute_language(query, "sql", None))
        → Session::execute_sql()
```

事务模式：
```python
tx = db.begin_transaction()         # 创建 Session + begin_transaction()
tx.execute_sql("INSERT ...")        # 同一个 Session 内执行
tx.commit()                         # Session::commit()
```

- `PyTransaction` 实现 `__enter__`/`__exit__` 上下文管理器，`__exit__` 时如果未 commit 则自动 rollback。
- `committed` / `rolled_back` 标志位防止重复操作。

#### Node.js (`crates/bindings/node/src/transaction.rs`)

```
Transaction::execute_sql(query, params)
  → execute_language_impl("sql", query, params)
    → session.execute_language(query, "sql", param_map)
```

- `Transaction` 的 `Drop` 实现自动 rollback（`transaction.rs:168-178`）。
- `execute_language_impl` 检查 `committed || rolled_back`，已终态时返回错误。
- 所有 execute 方法是 `async`（napi Promise），但内部实现是同步的（`#[allow(clippy::unused_async)]`）。

#### Go (`crates/bindings/go/transaction.go`)

```
tx.Execute(query)
  → C.grafeo_transaction_execute(tx.handle, cQuery)
    → C FFI: grafeo_transaction_execute()
      → session.execute(query)
```

- Go 的 `Transaction.free()` 是 GC finalizer，如果用户忘记 Commit/Rollback，finalizer 调用 `grafeo_free_transaction()` 释放 C 指针。
- **注意**：GC finalizer **不保证执行**，也不保证及时执行。如果用户忘记 commit/rollback，事务可能长时间挂起。
- `Commit()` 和 `Rollback()` 成功后清除 finalizer（`runtime.SetFinalizer(tx, nil)`）防止 double-free。

#### C FFI (`crates/bindings/c/src/database.rs`)

```
grafeo_begin_transaction(db)
  → db.inner.read().session()
  → session.begin_transaction()
  → Box::into_raw(GrafeoTransaction { session, committed, rolled_back })

grafeo_transaction_execute(tx, query)
  → tx.session.lock()
  → session.execute(query)

grafeo_commit(tx)
  → session.commit()
  → tx.committed = true
```

- C 层是**所有间接绑定的基础**。Go、C#、Dart 都通过 C FFI 调用。
- `GrafeoTransaction` 持有 `Mutex<Option<Session>>`，commit/rollback 后 session 仍在（但标记为 committed/rolled_back）。
- `grafeo_free_transaction()` 释放 `Box`，如果未 commit/rollback，Session drop 时**事务隐式消失**（不会自动 rollback——因为 Session drop 不等于 rollback）。

### 5.4 SQL/PGQ 特有的透传注意

SQL/PGQ 查询在所有语言中走同一条管线：

```
execute_sql(query)  →  execute_language(query, "sql", params)  →  Session::execute_sql()
```

但 `execute_sql_with_params` 走的是 `QueryProcessor` 路径（`session/mod.rs:3663-3674`），它用 `query_looks_like_mutation()` 做文本启发式判断来决定是否需要 auto-commit，而不是分析逻辑计划。这可能导致**误判**：

```rust
fn query_looks_like_mutation(query: &str) -> bool {
    let upper = query.to_ascii_uppercase();
    upper.contains("INSERT") || upper.contains("CREATE") || ...
}
```

如果一个 SELECT 查询的 WHERE 子句包含 "SET" 字样（如 `WHERE name = 'SETTLE'`），会被误判为 mutation。这不会导致错误，但会触发不必要的 auto-commit 包裹（对纯读无害，只是多一次 begin/commit）。

---

## 6. 容易让人误判的场景审计

### 6.1 "已经提交了"的误判

#### ❌ 误判 1：`db.execute_sql("INSERT ...")` 的返回值不代表数据已持久化到磁盘

```rust
// database/query.rs:182-184
pub fn execute_sql(&self, query: &str) -> Result<QueryResult> {
    self.with_session(|s| s.execute_sql(query))
}
```

auto-commit 成功后，数据在 MVCC 层面已可见（epoch 已推进），但：

- **WAL 写入是 best-effort**：`commit_inner` 中 WAL 写入失败只 `warn!` 不报错（`session/mod.rs:4081-4088`）。如果此时 crash，WAL 恢复可能丢失这次提交。
- **`.grafeo` 文件写入是惰性刷盘**：数据先进内存 arena，后续 flush/checkpoint 才落盘。

#### ❌ 误判 2：`commit()` 返回 `Ok(())` 但 WAL 日志写入失败被静默忽略

```rust
// session/mod.rs:4079-4089
if let Some(ref wal) = self.wal {
    if let Err(e) = wal.log(&WalRecord::TransactionCommit { transaction_id }) {
        grafeo_warn!("Failed to log transaction commit to WAL: {}", e);
        // ← 不返回错误！调用者以为一切正常
    }
}
```

**影响**：crash recovery 时可能认为该事务未提交，从而丢弃已提交的修改。数据在内存中是正确的，但重启后丢失。

#### ❌ 误判 3：C/Go/Dart 的 `grafeo_free_transaction()` 不等于 rollback

```c
// 如果用户忘记 commit/rollback 就直接 free：
GrafeoTransaction* tx = grafeo_begin_transaction(db);
grafeo_transaction_execute(tx, "INSERT ...");
grafeo_free_transaction(tx);  // ← 事务没有 commit 也没有 rollback
```

Session drop 时 `current_transaction` 中的 `TransactionId` 被丢弃，但：
- `TransactionManager` 中该交易状态仍为 `Active`
- PENDING 版本**没有被清理**（没有调用 `discard_uncommitted_versions`）
- 这些 PENDING 版本对外部不可见（脏读防护），但会**占用内存直到 GC**

Go 的 GC finalizer 也有同样问题：finalizer 调 `grafeo_free_transaction()` 但不做 rollback。

### 6.2 "读到最新数据"的误判

#### ❌ 误判 4：同一 Session 的两次 `execute_sql` 不保证可重复读

```rust
let session = db.session();
let r1 = session.execute_sql("SELECT ...");  // epoch = E1
// 此时另一个事务提交，epoch 推进到 E2
let r2 = session.execute_sql("SELECT ...");  // epoch = E2 ← 看到新数据！
```

没有显式事务时，`get_transaction_context()` 返回 `current_epoch()`。每次调用都会看到最新的已提交数据。如果你需要可重复读，**必须开启显式事务**。

#### ❌ 误判 5：`OwnedResultStream` 拉取的数据可能跨越 epoch 边界

```rust
// database/query.rs:59-72
let session = self.session();           // Session 创建
let (source, columns, deadline) = session.build_streaming_plan(query)?;
// Session drop
Ok(OwnedResultStream::new(source, columns, deadline))
// 用户后续调用 stream.next_chunk() 时，算子树引用的 store 没有 epoch 锁定
```

`build_streaming_plan` 在创建时获取了 `viewing_epoch`，物理算子用这个 epoch 做可见性判断。但算子持有的 store 引用是 `Arc`，不会因为 epoch 推进而改变看到的数据版本。所以**理论上 streaming 看到的数据是一致的**（epoch 在 plan 创建时已固定）。

但如果算子实现中有 bug（比如没有在创建时绑定 epoch，而是在每次 `next()` 时重新获取 current_epoch），就可能出现不一致。当前实现是安全的，但**这个安全依赖于 Planner 正确传递 epoch 到每个算子**。

#### ❌ 误判 6：`execute_sql_with_params` 的 mutation 检测可能误判

```rust
// session/mod.rs:3673-3674
let has_mutations = if self.identity.can_write() {
    Self::query_looks_like_mutation(query)  // ← 文本启发式
```

如果查询文本包含 "INSERT" 但实际上是 `SELECT * FROM t WHERE name LIKE '%INSERT%'`，会被误判为 mutation → 触发不必要的 auto-commit。反过来，如果 mutation 被误判为 read（理论上不太可能，但 `MERGE` 的某些写法可能绕过），mutation 不会被 auto-commit，**数据写入后不会被提交**。

---

## 7. 异常路径与悬空状态审计

### 7.1 commit 失败后的状态残留

```rust
// session/mod.rs:4011-4044
let commit_epoch = match self.transaction_manager.commit(transaction_id) {
    Ok(epoch) => epoch,
    Err(e) => {
        // 冲突检测失败：尝试回滚数据
        for graph_name in &touched {
            let store = self.resolve_store(graph_name);
            store.rollback_transaction_properties(transaction_id);
        }
        // ... 清理 CDC、savepoints、touched_graphs
        return Err(e);
    }
};
```

`current_transaction` 在 `take()` 时已经被清空（第 3995 行），所以 commit 失败后 session 回到"无事务"状态。但：

- `rollback_transaction_properties()` 是否完整清理了所有 PENDING 版本？这取决于 store 实现。如果 store 的 rollback 有遗漏（比如某些版本的 `mark_deleted` 没有被 undo），就会留下**半提交状态**。
- `TransactionManager` 中该交易的状态仍然是 `Active`（因为 `commit` 返回了 Err，没有调用 `abort`）。后续 GC 可以清理，但**在 GC 之前这个"僵尸交易"会阻止 min_active_epoch 推进**，导致版本链膨胀。

### 7.2 `OwnedResultStream` 在 Session drop 后的流

```rust
// database/query.rs:59-72
pub fn execute_streaming(&self, query: &str) -> Result<OwnedResultStream> {
    let session = self.session();
    let (source, columns, deadline) = session.build_streaming_plan(query)?;
    // session 在此 drop
    Ok(OwnedResultStream::new(source, columns, deadline))
}
```

Session drop 后：
- `active_streams` 计数器已经不存在了（Session 被 drop 了），所以没有 stream guard 保护。
- 物理算子通过 `Arc<dyn GraphStoreSearch>` 引用 store，store 的生命周期由 `GrafeoDB` 保证，所以算子仍然可以工作。
- 但如果 `GrafeoDB` 被 close/drop，store 被释放，stream 的下一次 `next_chunk()` 会 panic 或返回错误。

### 7.3 auto-commit 中 body 成功但 commit 失败

```rust
fn with_auto_commit<F>(&self, has_mutations: bool, body: F) -> Result<QueryResult>
where F: FnOnce() -> Result<QueryResult>,
{
    if self.needs_auto_commit(has_mutations) {
        self.begin_transaction_inner(false, None)?;
        match body() {
            Ok(result) => {
                self.commit_inner()?;   // ← 如果这里失败呢？
                Ok(result)              // ← 不会执行到这里
            }
            Err(e) => {
                let _ = self.rollback_inner();
                Err(e)
            }
        }
    } else { body() }
}
```

如果 `body()` 成功但 `commit_inner()` 失败（冲突检测失败）：
- `commit_inner` 内部已经做了 rollback（第 4014-4028 行），清理了 store 中的 PENDING 版本。
- 但 `body()` 返回的 `result` 被丢弃了——调用者收到的是 commit 错误，**不知道查询本身是成功的**。
- 调用者可能会重试，但如果冲突持续发生，就会陷入重试循环。

### 7.4 嵌套事务的 savepoint 回滚不完整

```rust
// session/mod.rs:3912-3918
if current.is_some() {
    drop(current);
    let mut depth = self.transaction_nesting_depth.lock();
    *depth += 1;
    let sp_name = format!("_nested_tx_{}", *depth);
    self.savepoint(&sp_name)?;
    return Ok(());
}
```

嵌套 `START TRANSACTION` 创建 auto-savepoint。嵌套 `ROLLBACK` 回滚到 savepoint。但 savepoint 只保存了 `(next_node_id, next_edge_id, undo_log_position)`——如果 savepoint 创建后发生了跨图操作，回滚到 savepoint 时**其他图的修改可能没有被正确回滚**。

### 7.5 `abort_all_active` 在 shutdown 时的暴力清理

```rust
// transaction/manager.rs:423-431
pub fn abort_all_active(&self) {
    let mut txns = self.transactions.write();
    for info in txns.values_mut() {
        if info.state == TransactionState::Active {
            info.state = TransactionState::Aborted;
            self.active_count.fetch_sub(1, Ordering::Relaxed);
        }
    }
}
```

shutdown 时直接标记所有活跃交易为 Aborted，但：
- **不调用 `discard_uncommitted_versions()`**：PENDING 版本留在 store 中。
- **不写 WAL TransactionAbort 记录**：crash recovery 不知道这些交易被 abort 了。
- 依赖后续 GC 清理，但如果 shutdown 后直接关闭进程，这些 PENDING 版本就**永远留在内存中了**。下次启动时 WAL recovery 应该能处理，但这依赖 WAL 的完整性。

---

## 8. 测试覆盖分析

### 8.1 实际被覆盖的场景

| 测试文件 | 覆盖内容 | 覆盖深度 |
|----------|---------|---------|
| `mvcc_integration.rs` | 快照隔离、read-own-writes、commit 后可见性、write-write 冲突、rollback 清理、GC | ✅ 深：直接操作 LpgStore + TransactionManager |
| `concurrent_sessions.rs` | 并发读/写 session、Barrier 同步、write-write 冲突 | ✅ 中：2 线程（CI 限制），覆盖了基本并发模式 |
| `seam_transaction.rs` | begin/commit/rollback 基本流程、嵌套事务、savepoint | ✅ 中：覆盖了 Session 级别的 API |
| `label_rollback.rs` / `merge_rollback.rs` / `set_property_rollback.rs` | 各类 mutation 的 rollback | ✅ 中：覆盖了 node/edge/property 级别的回滚 |
| `savepoint_undo.rs` | savepoint 创建 + rollback | ✅ 中 |
| `epoch_monotonicity.rs` | epoch 严格单调递增 | ✅ 浅：单线程验证 |
| `time_travel.rs` | `execute_at_epoch` 查看历史数据 | ✅ 中 |
| `lpg_graph_isolation.rs` | 30+ 测试用例，跨图事务隔离 | ✅ 深 |
| `streaming_results.rs` | streaming 等价性、early drop、mutation 拒绝、ORDER BY/aggregate 拒绝 | ✅ 中：覆盖了 happy path 和 rejection path |
| `sql_pgq.rs` / `sql_pgq_coverage_extended.rs` | SQL/PGQ GRAPH_TABLE 查询正确性 | ✅ 中：覆盖了 SELECT、WHERE、JOIN、aggregate |
| `error_paths.rs` | entity not found、query syntax error、double-commit | ✅ 中：覆盖了常见错误路径 |
| `transaction/manager.rs` (单元测试) | begin/commit/abort、epoch 推进、GC、write-write 冲突、SSI read-write 冲突、write skew、并发 Barrier 测试 | ✅ 深：包含了并发竞争条件的回归测试 |

### 8.2 "看起来安全"但实际覆盖不足的区域

#### ⚠️ 缺口 1：OwnedResultStream + Session 级事务的交互

`streaming_results.rs` 只测试了 `GrafeoDB::execute_streaming()`（一次性 Session），没有测试：
- 在显式事务中创建 `ResultStream<'session>`，然后 commit/rollback 时流还未关闭的场景
- `check_no_active_streams` 的 rejection 路径

#### ⚠️ 缺口 2：commit 失败后的数据一致性

`mvcc_integration.rs` 测试了 write-write 冲突检测，但没有测试：
- commit 返回 Err 后，`rollback_transaction_properties()` 是否完整清理了所有 PENDING 版本
- commit 失败后同一 Session 继续执行查询是否看到正确数据

#### ⚠️ 缺口 3：WAL + 事务的 crash recovery

`wal_recovery.rs` 和 `session_wal_durability.rs` 测试了 WAL 恢复，但没有测试：
- commit 的 WAL 写入成功但 epoch advance WAL 写入失败时的恢复
- `abort_all_active` 后 crash，重启时 PENDING 版本的处理

#### ⚠️ 缺口 4：跨语言绑定的事务语义

- Python 测试（60+ 文件）主要测试查询正确性，事务测试集中在 `test_transaction.py` 等少数文件
- Node.js 只有 `index.spec.mjs` 和 `streaming.spec.mjs`，事务测试有限
- Go 的 `grafeo_test.go` 和 `stream_test.go` 覆盖了基本事务和流，但没有测试 GC finalizer 的 auto-rollback 行为
- C 绑定有自己的单元测试（`database.rs:2294-2340`），覆盖了 commit/rollback happy path
- C# 和 Dart 有 `TransactionTests`，但主要测试 happy path

**没有测试的场景**：
- 绑定层的 double-commit/double-rollback 在所有语言中
- Go GC finalizer 触发时的事务状态
- Node.js `Transaction::Drop` 的 auto-rollback 在异步环境中的行为
- 多层绑定（C# → C FFI → Rust）的错误传播完整性

#### ⚠️ 缺口 5：`execute_sql_with_params` 的 mutation 误判

没有测试验证 `query_looks_like_mutation()` 的边界情况：
- 包含 "SET" 的 SELECT 查询是否被误判
- 不包含任何关键词的 mutation（如果存在）是否被漏判

#### ⚠️ 缺口 6：嵌套事务 + 跨图操作

`lpg_graph_isolation.rs` 测试了跨图隔离，但没有测试：
- 嵌套事务中 `USE GRAPH` 切换后 rollback 到 savepoint 的行为
- savepoint 回滚时跨图的 undo 完整性

### 8.3 总结：覆盖热力图

```
                    深度覆盖          中等覆盖          浅/未覆盖
                    ────────          ────────          ─────────
MVCC 核心           ████████          ████
事务 begin/commit   ████████          ████
冲突检测            ████████          ████
SSI/write skew      ████████          ████
Streaming happy     ████████          ████
Streaming reject    ████████          ████
SQL/PGQ 查询        ████████          ████
WAL recovery        ████████          ████
Auto-commit         ████████          ████
commit 失败清理                       ████████          ████
OwnedStream+Tx                        ████████          ████
绑定层事务                            ████████          ████
跨图 savepoint                        ████████          ████
mutation 误判                                           ████████
GC finalizer 行为                                       ████████
shutdown abort_all                                      ████████
```

---

## 附录：关键文件索引

| 文件 | 用途 |
|------|------|
| `crates/grafeo-engine/src/database/query.rs` | `GrafeoDB` 的所有 execute_* 方法 |
| `crates/grafeo-engine/src/session/mod.rs` | `Session` 结构体 + execute/commit/rollback/streaming |
| `crates/grafeo-engine/src/transaction/manager.rs` | `TransactionManager` + MVCC 冲突检测 |
| `crates/grafeo-engine/src/transaction/mod.rs` | MVCC 架构文档 + 模块导出 |
| `crates/grafeo-engine/src/query/executor/mod.rs` | `Executor` 物理算子执行 |
| `crates/grafeo-engine/src/query/executor/stream.rs` | `ResultStream` / `OwnedResultStream` / `StreamGuard` |
| `crates/grafeo-common/src/mvcc.rs` | `VersionInfo` / `VersionChain` / 可见性函数 |
| `crates/grafeo-adapters/src/query/sql_pgq/` | SQL/PGQ 解析器 + 翻译器 |
| `crates/bindings/c/src/database.rs` | C FFI 所有函数 |
| `crates/bindings/python/src/database.rs` | Python 绑定 |
| `crates/bindings/node/src/transaction.rs` | Node.js 事务绑定 |
| `crates/bindings/go/transaction.go` | Go 事务绑定 |
