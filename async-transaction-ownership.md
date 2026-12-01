# Peewee 异步层：连接与事务的任务归属

本文基于当前工作区代码（`peewee.py` 4.5.3，`playhouse/pwasyncio.py`）与本地运行验证，回答一个问题：

> 在外层 `async with db.atomic()` 中并发执行数据库工作，父任务最后回滚时，哪些工作真正属于这次事务？

结论先行：

- **归属的判定键是 `asyncio` 任务（`id(current_task())`），不是上下文、不是 greenlet、也不是“逻辑父子关系”。** 一个工作单元属于某事务，当且仅当它**在进入 `atomic()` 的那个 task 内、并且被内联 `await`**（没有被打包成新 task）。
- 一旦工作落到**另一个 task**（`create_task` / `gather` / `TaskGroup` / `shield` / `ensure_future` 等），它拿到的是一条**独立的连接和独立的事务栈**，父任务回滚**不会**撤销它，它会在自己结束时提交。上下文继承（contextvar、`greenlet.gr_context`）**不**把这层归属传下去。
- 因此“父任务回滚后到底撤销了哪些写入”在应用侧是**可预测的**：同一 task 内内联执行的都是事务的一部分；任何跨 task 的写入都是“部分提交”，与父事务无原子性关系。
- 额外但重要：即使**只有一个 task**，如果事务打开期间连接被判定为 `stale()` 并静默替换，后续写入会落到一条**自动提交的新连接**上而不属于原事务——这是代码级可解释的逃逸路径，见 §6。

---

## 1. 代码事实：状态对象与归属键

### 1.1 同步 Peewee 用线程本地；异步 Peewee 换成任务本地

同步 `Database` 在 `__init__` 里根据 `thread_safe` 选择状态容器（`peewee.py:3727-3732`）：

```python
if thread_safe:
    self._state = _ConnectionLocal()   # _ConnectionState + threading.local
    self._lock = threading.Lock()
else:
    self._state = _ConnectionState()
```

`_ConnectionState` 持有 `closed / conn / ctx / transactions / commit_callbacks`（`peewee.py:3647-3664`），并且 `set_connection()` 会**清空** `ctx / transactions / commit_callbacks`（`peewee.py:3659-3664`）。

异步层在 `AsyncDatabaseMixin.__init__` 里**无条件**把 `_state` 换成一个任务键控的 `_ConnectionState`（`playhouse/pwasyncio.py:227-236`）：

```python
super(AsyncDatabaseMixin, self).__init__(database, **kwargs)
self._state = _ConnectionState(release=self._release_conn)
```

> 推论：`thread_safe=False` 不能用来让多个 task 共享连接/事务，因为它会被上面这行覆盖；异步路径的隔离是**结构性的**。

### 1.2 真正的归属键：`asyncio.current_task()`

`_State` 里保存 `_task_id`、`_task` 与一份与同步版同构的 `conn / transactions / ctx / commit_callbacks`（`playhouse/pwasyncio.py:91-105`）。`_ConnectionState` 用字典 `_states: task_id -> _State` 管理（`playhouse/pwasyncio.py:108-117`），取值逻辑在 `_current()`（`playhouse/pwasyncio.py:119-147`）：

```python
task = asyncio.current_task()
if task is None:
    raise RuntimeError('Cannot determine current task')
tid = id(task)

try:
    state = self._cv.get()                  # ContextVar：只是“缓存”
    if state._task_id == tid:               # 关键：必须属于当前 task
        if tid not in self._states:
            self._states[tid] = state
        return state
except LookupError:
    pass

if tid in self._states:
    state = self._states[tid]
else:
    state = _State()
    state._task_id = tid
    state._task = task
    self._states[tid] = state
    task.add_done_callback(self._on_task_done)   # 只在新分支注册
self._cv.set(state)                         # 回填 ContextVar
return state
```

而 `db._state.conn / .transactions / .closed / .commit_callbacks` 都是属性，做 `self._current().xxx`（`playhouse/pwasyncio.py:175-193`）。**所以 `db.in_transaction()`（`peewee.py:4013`）报告的是“当前 task 的栈”，不是“数据库上真实开着的事务”。**

### 1.3 事务栈与 `atomic` 的嵌套判定

同步事务对象按 `transaction_depth()` 决定是 `BEGIN` 还是 `SAVEPOINT`（`peewee.py:5249-5261`）：

```python
def __enter__(self):
    if self.db.transaction_depth() == 0:
        self._helper = self.db.transaction(*args, **kwargs)
    elif isinstance(self.db.top_transaction(), _manual):
        ...
    else:
        self._helper = self.db.savepoint()
    return self._helper.__enter__()
```

异步的 Postgres 专用 `AsyncPgAtomic` 用同一判据，并记录 `_outermost`（`playhouse/pwasyncio.py:1138-1194`）：

```python
def __enter__(self):
    self._outermost = not self.db._state.transactions
    self._begin()
    self.db._state.transactions.append(self)
```

`transaction_depth()` 读的是**当前 task 的栈**。子任务栈为空（深度 0），所以即便父任务深度为 1，子任务进入 `atomic()` 也走 `_outermost=True` → 发起**真正的 `BEGIN`**。这是“子任务必然独立事务”的直接代码原因。

### 1.4 连接何时绑定、何时释放

- `aconnect()` 按当前 task 取/换连接（`playhouse/pwasyncio.py:272-288`）：`conn is None or conn.stale()` 时释放旧连接并 `set_connection(new)`。
- **异步 `set_connection` 只设置 `conn/closed`，不清空 `transactions`**（`playhouse/pwasyncio.py:202-205`）——与同步版（`peewee.py:3659-3664`）行为不同。§6 的逃逸就源于此。
- 连接的生命周期由 **task 结束回调**兜底：`_on_task_done` 在 task 完成时 pop 该 state、`reset()`、并把连接交回池（`playhouse/pwasyncio.py:149-166`）。
- `async with db` 的 `__aenter__/__aexit__` 是 `run(self.connect)` / `run(self.close)`（`playhouse/pwasyncio.py:401-406`）；`aclose()` 在 `in_transaction()` 时直接抛错（`playhouse/pwasyncio.py:293-297`）。
- 池底兜底会回滚“以事务状态被归还”的连接：SQLite（`pwasyncio.py:763-768`）、MySQL（`1002-1008`，注意 aiomysql 自身也会关闭处于事务中的连接，见 §10）、Postgres（`1257-1272`，显式走 `_top_xact.rollback()`）。

> 结论：事务的“真值”存在于两处——**数据库连接上的真实事务**，和 **当前 task 的 `_State.transactions` 栈**。两者靠“同一 task 内、不换连接”这一前提保持一致。打破前提（跨 task 或换连接），二者就会分叉。

---

## 2. “上下文继承” ≠ “连接/事务共享”（逐项拆解）

Python 的 `contextvars` 会在 `create_task` 时复制当前上下文给新 task；`greenlet_spawn` 还把 `g.gr_context = parent.gr_context`（`playhouse/pwasyncio.py:66-67`）显式共享给 greenlet。**但这两者都不等于状态共享**，原因如下。

### 2.1 ContextVar 只是缓存，归属靠重定位

子任务启动时，`_cv.get()` 确实会拿到**父任务的那个 `_State` 对象**（上下文复制带来的引用）。但 `_current()` 立刻用 `state._task_id == tid` 判定它不属于自己，于是改从 `_states[tid]` 取或新建，再 `_cv.set()` 覆盖（`pwasyncio.py:126-146`）。

实测（Postgres，gather 出两个子任务）：

```
parent:  state=<P>  depth=1  in_tx=True
child_a: inherited_state_id == <P>   # 上下文确实继承了父 state 的引用
         own_state_id != <P>         # 但 _current() 换成了自己的 state
         depth=0  in_tx=False
child_b: 同上
```

即：**继承到的是“父 state 的引用”，用起来的却是“自己的 state”**。继承影响的是 GC 可达性，不是事务归属。

### 2.2 greenlet 共享的是 context，不是 state

`db.run(fn)` 走 `greenlet_spawn`（`pwasyncio.py:50-77`），greenlet 与父协程共享 `gr_context`。因此 `await db.run(lambda: db._state._current())` 在**同一个 task 内**看到的 state/连接/深度与外部完全一致（实测一致）。这解释的是“同步 Peewee 代码为何能在异步环境里看到事务”，与“跨 task 是否共享”无关。

### 2.3 哪些写法会新建 task（决定归属）

同一台机、Python 3.12.3 实测：

| 构造 | 是否新建 task | 是否仍在父事务内 |
|---|---|---|
| `await coro()` 直接内联 | 否 | **是** |
| `await db.run(sync_fn)` / `db.run` 内多查询 | 否 | **是** |
| `asyncio.wait_for(coro, timeout>0)` | 否（3.12） | **是** |
| `async with asyncio.timeout(...)` | 否 | **是** |
| `asyncio.create_task(coro)` | 是 | 否 |
| `asyncio.gather(coro, ...)` | 是（每个 coroutine 各自成 task） | 否 |
| `asyncio.TaskGroup().create_task(...)` | 是 | 否 |
| `asyncio.shield(coro)` | 是 | 否 |
| `asyncio.ensure_future(coro)` | 是 | 否 |
| `asyncio.to_thread(fn)` | 另起线程（无线程内 task） | 否；`db.in_transaction()` 在其内抛 `RuntimeError`（见 §8 约束 13） |

**版本注意（未在本环境多版本验证）：** 上表 `wait_for` 的结论是本机 3.12 实测；`tasks.py` 中 `wait_for` 在 `timeout<=0` 分支显式 `ensure_future(fut)`（`/usr/lib/python3.12/asyncio/tasks.py`），因此 `wait_for(coro, 0)` 会新建 task。3.11 及更早版本的 `wait_for` 对任何超时都 `ensure_future` 包装。**这部分结论属于“未得到运行证实”**：本机仅装了 3.12，且外网被限，无法核对其他解释器版本。应用应按目标解释器版本单独实测，而不是套用本表。

---

## 3. 运行验证矩阵（独立任务设计下，谁生谁死）

环境：Python 3.12.3；PostgreSQL 16.2（`pgserver` 内嵌，unix socket）；`asyncpg` 0.32.0；`aiosqlite` 0.22.1；`greenlet` 3.5.6；SQLite 3.45.1。所有“存活”判定都是父 `atomic()` 回滚后重新查询得到的。

Postgres，父事务内写入后再并发子任务，父最后 `raise` 回滚：

| 子工作 | 子 task 内 `depth` | 父回滚后是否存活 |
|---|---|---|
| `await U.acreate(...)` 内联 | 1 | 否（随父回滚） |
| `await db.run(fn)` 内联 | 1 | 否 |
| `asyncio.gather(child, child)` | 0 | **是**（各自提交） |
| `asyncio.TaskGroup` 子任务 | 0 | **是** |
| `asyncio.shield(coro)` | 0 | **是** |
| `create_task(...)` 且父等它结束后再回滚 | 0 | **是** |
| 子任务里再 `async with db.atomic()` | 自己的 1 | **是**（子事务完整提交） |

`after_commit` 也随之按 task 分裂：子任务里注册的回调在**子任务自己的提交**时触发；父事务回滚时父的回调被丢弃（实测 `callbacks == [('child','c1'), ('child','c2')]`，无 `parent`）。

---

## 4. 并发写入的可见性

“可见性”由**数据库隔离级别**决定，peewee 的独立连接只是让每个 task 成为一个独立会话，从而让这些规则真正生效。

### 4.1 Postgres（实测 16.2）

- READ COMMITTED（asyncpg 默认）：
  - 父未提交的写入对子任务**不可见**（子 `SELECT` 看不到父刚插入的行）。
  - 子提交后，父在**同一事务内的下一条语句**能看到它（每条语句取新快照）：实测父事务内 `before=0 → 子提交 → after=1`。
  - 父未提交 → 子不可见：实测 `child sees parent uncommitted row: False`。
- REPEATABLE READ（`isolation_level='REPEATABLE READ'`）：父在同一事务内**看不到**子提交的写入（实测 `before=1 → after=1`），尽管子行最终已提交。
- 父事务中任一条语句报错会让整个事务进入 aborted 状态，后续语句一律 `InFailedSQLTransactionError`（实测），直到回滚。这是“共享父事务”时要额外付出的错误处理成本。

### 4.2 SQLite（实测 3.45.1 / aiosqlite）

- WAL 模式：父事务内的读**看不到**子任务已提交的写入（读快照隔离），但父回滚后能看到（实测 `parent after child commit: 0` → `after rollback: 1`）。
- rollback-journal（非 WAL）：父的读事务持有 SHARED 锁，子写入的 COMMIT 需要 EXCLUSIVE → 在 `busy_timeout` 内拿不到锁即 `database is locked`（实测父只读也会让子写失败）。

> 可见性小结：**跨 task 的提交对父事务的可见性完全由隔离级别决定**，peewee 不做任何额外保证；“父能不能看到子的结果”和“父回滚会不会撤销子”是两个独立问题。

---

## 5. 回滚范围与锁等待之间的关系

回滚范围 = **该 task 自己的事务**。锁等待发生在**数据库层**，由父/子连接之间对同一行/同一库的锁竞争决定。两者叠加产生了几类典型失败：

1. **父持锁 + 父等待子 → 应用级死锁**
   父事务先更新行（持有行锁），再 `await` 一个子任务；子任务在自己的连接上更新同一行，阻塞在父的行锁上；父又在等子 → 双方互等。
   - Postgres 无法自行检测（形成等待环的“另一方”是 Python 侧的 `await`，不是数据库等待者），只会无限等待，直到 `lock_timeout` / `statement_timeout` / 外部取消。实测：给子任务设 `statement_timeout=1500ms` 后才以 `canceling statement due to statement timeout` 退出。
   - SQLite 单写者：子写阻塞在父的写锁上，`busy_timeout`（connect `timeout` / `PRAGMA busy_timeout`，`peewee.py:4261-4272`）到期后 `database is locked`。实测 `timeout=2` 时子任务 2.0s 后失败。

2. **父持锁 + 父不等子（fire-and-forget）→ 子等父释放后继续**
   父回滚释放行锁，子随即可执行。实测：父写 `bal=99` 未提交，子 `UPDATE bal=bal+10` 阻塞；父回滚后子读到 `1` 并写成 `11`（子的事务在父锁释放后才推进）。此时子的“成功”完全独立于父的成败。

3. **连接池/单连接上限造成的等待**
   - `pool_size=3` 且 5 个子任务各自持有连接：第 4、5 个在 `acquire_timeout`（默认 10s，实测设 1.5s）后 `Timed out acquiring connection from pool`。
   - `:memory:` SQLite 被强制 `pool_size=1`（`pwasyncio.py:841-846`），父在事务中占住唯一连接时，任何子任务都拿不到连接，等到 `acquire_timeout` 抛错。实测：`pool_size=1` 下子任务 `Timed out acquiring connection from pool (acquire_timeout=1.0)`，父事务本身不受影响（父写入仍回滚）。
   - 文件库 `pool_size=1` 同理。

4. **部分提交的“半成品”状态**
   父回滚后，子已提交的 A 表写入保留、父对 B 表的写入被撤销——应用看到的是一个**从未存在过的中间状态**。这不是锁问题，而是“独立事务 + 部分提交”的本质代价。

---

## 6. 单任务内的逃逸：stale 连接被静默替换

这条与并发无关，但直接关系到“哪些工作真正属于这次事务”，且在代码里是可解释的：

- `aconnect()` 在 `conn.stale()` 时换一条新连接，并 `set_connection(new)`（`pwasyncio.py:276-288`）。
- 异步 `set_connection` **只设置 `conn/closed`，不清空 `transactions` 栈**（`pwasyncio.py:202-205`）；而同步版 `_ConnectionState.set_connection` 会清空 `ctx / transactions / commit_callbacks`（`peewee.py:3659-3664`）。实测对比：同一个 `_State` 上手工 `set_connection()` 后，异步状态 `depth` 仍为 1、栈内容原样保留；同步状态则被清空。二者行为不同，正是逃逸的代码根因。

实测（另一 task 调 `pg_terminate_backend` 杀掉父连接后，父任务继续写）：

```
write succeeded; depth reported = 1 ; new conn pg in_tx = False
rows: ['post_auto']
post_auto escaped rollback? True
```

即 `post_auto` 这条写入“看起来在事务里”（`transaction_depth()==1`），**实际不在**。这类事件可由连接被防火墙/超时/`terminate` 触发。缓解：事务内对连接做健康检查、避免长时间空转事务、把“提交/回滚是否真的发生在原连接”作为可观测指标。

---

## 7. 两种设计的代价评估

### 7.1 设计 A：共享事务（父 task 与子工作共用一条连接、一个事务栈）

要让“子任务真正并入父事务”，至少需要：借用父连接、共享事务/savepoint 栈、禁止子任务结束时释放父连接、并对同一连接上的操作做串行化。现有代码一样都没有，而且每一层都会反噬：

| 需求 | 代码现状 / 实测代价 |
|---|---|
| 在多个 task 间用同一连接 | `AsyncConnectionWrapper` 为每条连接配一把 `asyncio.Lock`，`execute()` 全程持锁（`pwasyncio.py:670-696`）——并发查询退化为串行。流式 `iterate()` 期间其他 task 会拿到 `InterfaceError`（`pwasyncio.py:675-689`）。 |
| 驱动层并发安全 | asyncpg 对同一连接并发操作直接报 `InterfaceError: cannot perform operation: another operation is in progress`（实测，两个子任务各开 `atomic()` 抢同一连接时必现）。 |
| savepoint 交错 | savepoint 是 LIFO 栈；两个子任务各自 `SAVEPOINT sp_x` 后交错执行，一个 `ROLLBACK TO sp_A` 会把兄弟 task 已 `RELEASE` 的写入一并带走。实测：B“released its savepoint”后仍随 A 的 rollback 消失，最终 `rows: []`。 |
| 任务结束释放连接 | 借用者 task 结束时 `_on_task_done` 会把它持有的连接交回池并重置（`pwasyncio.py:149-166`）。实测：子任务借用父连接后结束，池打印 `Resetting connection with an active transaction`，父事务随后 `connection was closed in the middle of operation`，父的写入全部丢失。 |
| `after_commit` / 回调归属 | 回调存在共享 state 里，兄弟提交会把父的回调提前“燃烧”或清空，边界不再对应事务。 |
| 逻辑上的原子性 | 即便上述都抹平，还要在应用层定义“谁拥有最外层 BEGIN/COMMIT”；peewee 的 `_outermost` 判定基于**当前 task 栈**（`pwasyncio.py:1173-1175`），共享栈会让这个判定失真。 |

**代价总结**：共享事务要同时解决 ①借用连接的释放抑制、②单连接上的全局串行化、③savepoint 的线性化、④回调归属。它换来的是“跨 task 原子性”，但把并发收益几乎全部抵消，且引入新的正确性风险（交错回滚、误释放）。

### 7.2 设计 B：独立任务事务（当前实现）

| 维度 | 代价 |
|---|---|
| 原子性 | 父回滚不撤销子；没有跨 task 的 all-or-nothing。应用需自行补偿（幂等、outbox、对账）。 |
| 可见性 | 父看不到子未提交；父是否看到子已提交取决于隔离级别（RC 看得到，RR/WAL 看不到）。 |
| 锁 | 父持锁又等子 = 应用级死锁；SQLite 单写者更严重；只能靠 `lock_timeout`/`statement_timeout`/`busy_timeout` 兜底。 |
| 连接 | 每个并发子任务各占一条连接；受 `pool_size`/`acquire_timeout` 约束（`:memory:` 强制 1）。 |
| 可观测性 | `db.in_transaction()` / `transaction_depth()` 只回答“本 task”，不能用来判断“这条写入属于父事务”。 |
| 优点 | 无共享可变状态；回滚隔离干净；驱动安全（一连接一操作）；并发是真并发；与 `_on_task_done` 的自动清理模型自洽。 |

**推荐**：需要原子性的工作，**不要**用 `create_task/gather/TaskGroup/shield` 拆出去；确实要并发时，把它放到事务之外，或显式接受“每个单元各自提交 + 可补偿”。

### 7.3 如果确实想要“并发但同事务”

peewee 当前不提供该能力。可落地的替代：

1. **单 task 内 fan-in**：用 `db.run(sync_fn)` 把多查询逻辑写在一个同步函数里，在同一个 greenlet/连接上顺序执行（事务语义完整，牺牲并行度）。
2. **事务外并发、事务内只做一次聚合写**：并发阶段只读/计算，写回阶段在父 task 内单点提交。
3. **两阶段/outbox**：子任务各自提交到暂存表，父事务成功后再“晋升”，失败则清理——把原子性换成可补偿性。

---

## 8. 应用可遵守的调用约束（checklist）

**归属规则**

1. 只有“进入 `atomic()` 的那个 task 内、被内联 `await`”的工作属于该事务。
2. 禁止在 `atomic()` 内出现：`asyncio.create_task` / `gather` / `TaskGroup` / `shield` / `ensure_future` / `asyncio.to_thread` / 线程池提交。它们会把工作移出事务。
3. `await db.run(fn)` 与内联 `await` 等价（同 task、同连接），是组织多查询事务逻辑的首选。
4. 事务内不要 `await` 非数据库的长时间等待（`sleep`、网络 RPC），否则会持锁阻塞子任务。

**运行时自检**

```python
def owner_of_current_tx(db):
    state = db._state._current()          # 内部 API，仅用于诊断/断言
    return {
        'task': id(asyncio.current_task()),
        'owns_state': state._task_id == id(asyncio.current_task()),
        'depth': len(state.transactions),
        'conn': id(state.conn) if state.conn is not None else None,
        'closed': state.closed,
    }

def assert_still_in_tx(tx_task_id, tx_conn_id, db):
    cur = asyncio.current_task()
    if id(cur) != tx_task_id:
        raise RuntimeError('work escaped the transaction: new task')
    if id(db._state.conn) != tx_conn_id:
        raise RuntimeError('work escaped the transaction: connection swapped')
```

在 `atomic()` 入口记录 `tx_task_id = id(asyncio.current_task())`、`tx_conn_id = id(db._state.conn)`；所有本应属事务的写入前断言两者不变。这能同时抓住“跨 task 逃逸”和 §6 的“连接被替换”。

**生命周期**

5. 事务内不要调用 `close_pool()`（实测会 `IndexError: pop from empty list` 并破坏后续回滚）；`close_pool()` 放在应用退出时。
6. `aclose()` 在事务中会抛 `OperationalError`；连接由 task 结束回调或 `async with db` 回收，不必手动关事务内的连接。
7. `after_commit` 只登记与“本 task 事务”相关的副作用；需要跨 task 的收尾，用 outbox/轮询，不要指望父事务回滚能撤销子任务的回调。

**后端相关**

8. Postgres：明确隔离级别。RC 下父能看到子已提交的写入，RR 下看不到；不要把“看不到”误判为“没提交”。事务内一条语句报错即污染整个事务，需回滚重来。
9. SQLite：单写者。并发写建议 WAL + 短事务；在 `pool_size=1`/`:memory:`（后者被强制为 1，`pwasyncio.py:841-846`）下，只要父事务仍持有这唯一连接，并发子任务就会在 `acquire_timeout` 失败。
10. 所有后端：给子任务设 `statement_timeout`/`lock_timeout`（PG）或 `busy_timeout`（SQLite），否则“父等子、子等父锁”会无限挂起。
11. 不要在事务进行中让连接被外部 `terminate`/超时断开后继续写入——那会静默落到自动提交的新连接上（§6）。

**并发构造**

12. `wait_for` 的 task 语义**按解释器版本实测**，不要跨版本假设（见 §2.3 未验证说明）。
13. `to_thread` 里的同步 Peewee 代码看不到异步状态：没有线程内的 `asyncio` task，`db.in_transaction()` 抛 `RuntimeError: no running event loop`，`is_closed()` 则吞掉异常返回 `True`（`pwasyncio.py:477-481`）；实际查询会命中 `MissingGreenletBridge`（`pwasyncio.py:247-252`）。线程内不要碰异步 `db`。

---

## 9. 证据、版本与局限

**已运行验证**（本机）

- 环境：Python 3.12.3、PostgreSQL 16.2（`pgserver` 内嵌实例，unix socket）、asyncpg 0.32.0、aiosqlite 0.22.1、greenlet 3.5.6、SQLite 3.45.1。
- 覆盖：任务归属（gather/TaskGroup/shield/create_task/内联/wait_for）、回滚范围、`after_commit` 分裂、RC/RR 可见性、WAL/rollback-journal 可见性与锁、行锁等待与释放、池耗尽、`:memory:` 单连接、stale 连接替换逃逸、错误污染事务、取消（`task.cancel()` 以 `CancelledError` 展开 `atomic()` 的 `__aexit__`，回滚**该 task 自己**的未提交事务；父事务不受影响）、`to_thread`/`call_soon` 等非 task 上下文。
- 仓库自带异步测试：`python runtests.py -a` 在本地 `aiosqlite` 下 **379 通过、210 跳过**（跳过项为未安装的可选扩展/后端），其中 `test_gather_inside_atomic` 等用例与本文结论一致。

**代码阅读但未运行验证**

- **MySQL / MariaDB**：本机无 MySQL 服务，未跑 `AsyncMySQLDatabase`。相关结论仅来自代码：`_pool_release` 先判 `get_transaction_status()` 再 `rollback`（`pwasyncio.py:1000-1008`）；aiomysql 的 `Pool.release()` 对“仍在事务中”的连接直接 `close()` 而不复用（读的是已安装的 `aiomysql 0.3.2` 源码）。据此推断 MySQL 也是“每 task 独立连接、归还时回滚/丢弃”；**这是推断，不是运行结论**，上线前应用 `AsyncMySQLDatabase` 复跑本文的归属矩阵。
- **CockroachDB / APSW / Cython 加速的 sqlite 扩展**：未验证。
- **`wait_for` 在 3.11 及更早**：未验证（见 §2.3）。
- **任务 id 复用（ABA）**：`_current()` 的 `state._task_id == tid` 分支（`pwasyncio.py:126-132`）理论上会在“旧 task 释放、新 task 复用同一 `id()`”时让新 task **采纳**一个陈旧 `_State`。该分支我用构造状态复现过（判定为“adopted”，且**不会**重新注册 `add_done_callback`，因此其连接要等 `close_pool` 才释放），但在 3000 次连续/成批 `create_task` 中**未观察到自然发生的 id 复用**。需要强调：由于 `_on_task_done` 会 `reset()` 该 state（清空 `transactions`、`closed=True`，`pwasyncio.py:149-157`），即使被采纳，**也不会借此并入一个仍然存活的事务**；可观察后果主要是“连接延迟释放/读到已关闭状态”，而非回滚范围错误。此前压测里出现的 `duplicate_state` 计数，经核对是 `id()` 在对象被回收后被复用造成的测量伪影，不是真实共享。

**方法论约束**

- 所有关于“归属”的断言，都以 **`id(asyncio.current_task())` 与 `id(state)`/`id(conn)` 的运行时对比**为准，不以“代码看起来在 `async with` 块内”为准。
- 文中“可见”“存活”均指回滚/提交后重新查询数据库得到的结果，而非仅看返回值。
- 未在本机运行的后端结论已在上面单列，避免把“读代码推断”表述为“运行证实”。

---

## 10. 最小复现片段

**跨 task 逃逸（PostgreSQL）**

```python
async def child(name):
    await db.aconnect()            # 子 task 自己的连接
    await User.acreate(name=name)  # 子 task 自己的事务（autocommit 写入）

try:
    async with db.atomic():
        await User.acreate(name='parent')
        await asyncio.gather(child('c1'), child('c2'))
        raise RuntimeError('abort')
except RuntimeError:
    pass
# 结果：'parent' 被回滚，'c1'、'c2' 已提交。
```

**归属探针**

```python
tid = id(asyncio.current_task())
async with db.atomic():
    cid = id(db._state.conn)
    await db.run(some_multi_query_fn)     # 安全：同 task、同连接
    # await asyncio.create_task(other())  # 不安全：新 task，必离开本事务
    assert id(asyncio.current_task()) == tid
    assert id(db._state.conn) == cid
```

**stale 连接替换导致写入逃逸（PostgreSQL）**

```python
async with db.atomic():
    await User.acreate(name='pre')
    pid = await db.run(lambda: db.execute_sql('SELECT pg_backend_pid()').fetchone()[0])
    async def kill():
        await db.aconnect()
        await db.run(lambda: db.execute_sql('SELECT pg_terminate_backend(%d)' % pid))
    await asyncio.create_task(kill())
    await db.run(User.create, name='post_auto')   # 落到新连接，autocommit 生效
    raise RuntimeError('abort')
# 'pre' 被回滚；'post_auto' 存活，尽管 transaction_depth() 仍报告 1。
```
