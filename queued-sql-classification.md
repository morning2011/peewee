# SqliteQueueDatabase 读写分流排查报告

排查对象：`playhouse/sqliteq.py`（`SqliteQueueDatabase` / `Writer` / `AsyncCursor`），
并结合 `peewee.py` 中 ORM 消费游标的路径与 `tests/sqliteq.py` 的行为测试。

---

## 1. 读写判定如何影响执行线程、结果取得与异常时点

### 1.1 分流判定的实际实现

分流的全部逻辑只有一行（`playhouse/sqliteq.py:249-259`）：

```python
def execute_sql(self, sql, params=None, timeout=None):
    if sql.lower().startswith('select'):
        return self._execute(sql, params)      # 调用方线程、调用方连接，同步执行
    cursor = AsyncCursor(...)
    self._write_queue.put((QUERY, cursor))     # 其余一律进写队列
    return cursor                              # 立即返回，语句尚未执行
```

- 以 `select` 前缀（小写化后）开头的语句：**在调用方线程、调用方线程自己的连接上同步执行**，行为与普通 `SqliteDatabase` 一致。
- 其余一切语句：**不进当前线程执行**，而是包装成 `AsyncCursor` 放入队列，由唯一的写线程（`Writer.run`，`sqliteq.py:125-141`）在它自己持有的长连接上串行执行（`Writer.execute`，`sqliteq.py:177-186`）。

### 1.2 判定的误判面

`startswith('select')` 是纯字符串嗅探，两个方向都会误判：

被误判为"写"（进队列、被串行化，读时延被写积压抬高）：

- `WITH x AS (...) SELECT ...`（读 CTE）——首词是 `with`；
- `EXPLAIN SELECT ...` / `EXPLAIN QUERY PLAN ...`；
- 前导空白、注释或括号：`(SELECT ...)`、`-- comment\nSELECT ...`；
- 独立 `VALUES (...)`、读型 `PRAGMA`（如 `PRAGMA table_info`）。

被误判为"读"（在调用方连接上直接执行，绕过写线程串行化）：

- `SELECT` 中调用了有写副作用的用户自定义函数（`SELECT my_udf_that_writes()`）。
  在 WAL 下这会在一个读快照里尝试升级为写事务，可能抛 `SQLITE_BUSY` /
  `cannot start a write transaction within a read transaction`，且该写与写线程
  并发，失去了队列本应提供的串行保证。

### 1.3 结果取得的时点：拿到游标 ≠ 写入完成

写路径上 `execute_sql` **立即返回** `AsyncCursor`，此刻语句只是排进队列。
真正的同步发生在第一次"触碰结果"时（`AsyncCursor._wait`，`sqliteq.py:51-57`）：

- `lastrowid` / `rowcount` / `description` / 迭代 / `fetchone` / `fetchall`
  都会先 `_wait()` 阻塞，直到写线程执行完毕并 `event.set()`；
- 写线程在 `set_result` 里就 `cursor.fetchall()` 把全部行物化（`sqliteq.py:43-49`），
  调用方拿到的是内存中的行，不是活游标；
- 等待受 `results_timeout` 限制，超时抛 `ResultTimeout`（`sqliteq.py:53-54`）。

ORM 侧的消费点决定了阻塞发生在哪里：

- `Insert.handle_result` → `database.last_insert_id(cursor)` → `cursor.lastrowid`
  （`peewee.py:3034-3039`, `3969-3974`）——所以 `User.create(...)` 表面上仍"同步"返回主键；
- `_WriteQuery.handle_result` → `rows_affected(cursor)` → `cursor.rowcount`
  （`peewee.py:2788-2791`）——`Update/Delete.execute()` 同理阻塞；
- 若调用方根本不读结果（fire-and-forget），则**永远不阻塞，写入是否成功无人知晓**。

### 1.4 异常到达调用方的时点

异常不在 `execute_sql` 调用点抛出，而是被写线程捕获、存进 `AsyncCursor._exc`
（`sqliteq.py:181-186`），在调用方**首次访问结果时**重抛（`sqliteq.py:55-56, 62-63`）。
`tests/sqliteq.py:65-69` 精确地验证了这一点：

```python
curs = self.database.execute_sql('foo bar baz')        # 不抛
self.assertRaises(OperationalError, curs.fetchone)     # 这里才抛
```

由此产生三种"异常时点漂移"：

1. `IntegrityError` 等实际错误延迟到读 `lastrowid`/`rowcount` 时才出现——
   堆栈指向的是结果访问点，不是 SQL 提交点（`test_integrity_error` 之所以能在
   `User.create` 上断言到异常，只是因为 `create` 内部会去读主键）；
2. 调用方不碰游标，异常被**静默吞掉**；
3. 写线程暂停/关闭时，异常被替换成 `WriterPaused` / `ShutdownException`
   （`sqliteq.py:155, 292`），同样延迟到结果访问时才到达。

### 1.5 与 WAL 并发及应用调用顺序的关系

构造器强制 `journal_mode='wal'`（`sqliteq.py:231-241`）并强制
`check_same_thread=False`（`sqliteq.py:198`）。WAL 保证的是**连接级**并发：
多个读连接 + 一个写连接互不阻塞。本模块把"一个写连接"落实为写线程独占的长连接
（`Writer.run` 里 `self.database.connection()`，线程局部状态，`sqliteq.py:126`）。

但 WAL 不保证、本模块也没有提供**调用顺序 → 可见性**的传递：

- 队列只串行化写与写之间的顺序；**读完全绕过队列**。应用代码里
  "先 `insert` 后 `select`"的调用顺序，在执行层面变成"写入排队（未执行）→
  读在自己的连接上立即执行"，于是读不到刚写的数据——read-your-writes 被破坏。
  只有当应用触碰了写游标（如 `create()` 读主键）间接等到写完成，后续的
  **新**读才能看到数据。
- 即使写已提交，WAL 读连接看到的是**自己读事务开始时**的快照。autocommit 下
  每条 `SELECT` 都是新快照，所以"写完成之后再发起的 SELECT"可见；但若读连接
  持有未结束的读事务/快照，仍看不到新数据。
- 事务被整体禁用（`atomic = transaction = savepoint = __unsupported__`，
  `sqliteq.py:320-322`）：`BEGIN` 会被排队到写线程，而后续语句可能在别的线程
  连接上执行，事务边界无法跨线程维持，故每条写在写连接上各自 autocommit。
  这意味着"多条写要么全成要么全败"在队列模型下天然不成立。
- `stop()`（`sqliteq.py:274-294`）会等队列排空，是唯一的"此前所有写已落库"
  的粗粒度屏障；`pause()`/`unpause()` 期间入队的写以 `WriterPaused` 失败。

**小结**：进入队列 ≠ 读已可见；拿到 `AsyncCursor` ≠ 写入完成；写完成（事件触发）
≠ 所有连接的旧快照可见。三者在时间上两两解耦，这正是"读时延与可见性难以解释"
的根源：读时延取决于写队列积压（被误判进队列的读更甚），可见性取决于调用方是否
恰好触碰了写游标以及读连接快照的新旧。

---

## 2. 更可靠分流方案的取舍

### 2.1 候选方案对比

| 方案 | 可靠性 | 代价 | 适用面 |
|---|---|---|---|
| A. 改进字符串嗅探（去空白/注释、首词白名单） | 中：`WITH`、`PRAGMA`、`EXPLAIN`、含副作用 UDF 的 SELECT 仍歧义 | 低，纯本地解析 | 兜底，不能作为唯一依据 |
| B. ORM 层按查询类型路由（重写 `Database.execute(query)`，按 `SelectBase` / `_WriteQuery` / DDL 分流） | 高：peewee 在编译前就知道语句性质 | 需与 `execute_sql` 双入口保持一致 | 仅 ORM 生成的语句 |
| C. SQLite 语句自省（`sqlite3_stmt_readonly` / authorizer） | 最高，prepare 后可知 | CPython `sqlite3` 未暴露 `stmt_readonly`；authorizer 需先 prepare，跨线程移交连接/语句工程复杂 | 不现实作为通用方案 |
| D. 调用方显式声明（`execute_sql(..., write=True)` 或 `read_sql()/write_sql()`） | 最高 | 把负担推给调用方 | 一切裸 SQL 的最终手段 |

### 2.2 推荐取舍：ORM 类型路由（B）+ 安全默认 + 显式声明（D）

1. **ORM 生成的语句走类型路由**。`Database.execute(query)`（`peewee.py:3881-3884`）
   在编译 SQL 之前就持有查询对象，`Select`/`Insert`/`Update`/`Delete`/DDL 类别明确，
   不依赖任何字符串猜测。这覆盖了绝大多数应用流量，也顺带修正了
   `WITH ... SELECT`、`EXPLAIN` 这类被误进写队列的读。
2. **裸 SQL 保持"非白名单即写"的安全默认**。分流错了方向，代价是不对称的：
   读被误判为写，只是时延变差（串行化、结果被 `fetchall` 物化）；写被误判为读，
   则破坏串行化、与写线程并发，在 WAL 下直接报 `SQLITE_BUSY`。
   因此未知语句必须默认进写队列，宁可慢、不可错。
3. **下列情况字符串与类型都判不了，必须由调用方声明意图**：
   - 裸 SQL 字符串（`db.execute_sql("...")`、`SQL()` 节点、`RawQuery`）——
     没有查询对象可路由；
   - `WITH` CTE——SQLite 允许 CTE 里嵌 `INSERT/UPDATE/DELETE ... RETURNING`，
     读写在文法上歧义；
   - `PRAGMA`——读型与写型（如 `PRAGMA journal_mode=...`）同形；
   - `EXPLAIN`——被解释的语句才是真实性质；
   - 含写副作用 UDF 的 `SELECT`——只有调用方知道函数是否写库；
   - `VACUUM`、`ATTACH`、事务控制语句——既非普通读也非普通写，
     在队列模型下需要专门语义（当前实现选择直接禁用事务）。

### 2.3 分流改进了，时序语义也不会变

需要向应用明确：即使分流完全准确，以下三条仍然成立，且属于该模块的设计语义而非缺陷：

- **取得游标不等于写入完成**——`execute_sql` 返回时语句只在队列里；确认完成
  必须触碰结果（`rowcount`/`lastrowid`/迭代）或显式等待；
- **进入队列不代表读取已能看见新数据**——读走独立连接、独立 WAL 快照，
  可见性以"写线程提交完成 + 读方开启新快照"两者同时满足为准；
- **异常到达时点取决于结果访问**——不读结果的写，其失败（含 `WriterPaused`、
  `ShutdownException`、`ResultTimeout` 之外的任何 SQL 错误）不会主动到达调用方。

因此应用层若需要"写完立即可读"，应在写后显式等待结果（或封装一个
`execute_write(...)` 帮助函数在内部等待并返回行数/主键），而不是依赖调用顺序。
