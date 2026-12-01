# joined-model-identity.md — Peewee 关联加载方式选型报告

**主题**：单条多表 JOIN 把一行 SQL 结果还原成关联模型，与关系预取（`prefetch` / `with_related(Load)`）在**空关联、部分投影、重复关联行**下对属性访问、额外查询和实例身份的真实影响，以及应用应如何选择。

**代码基线**：本仓库 Peewee `4.5.3`，单文件实现 `peewee.py`（9595 行）。文中 `peewee.py:行号` 均对应当前 checkout。
**实证方式**：`_identity_scratch/probe.py` 用 SQLite 内存库构造 User/Profile/Tweet/Note/Favorite 关系，55 项行为断言全部通过；仓库自带 `tests/with_related_tests.py`、`tests/prefetch_tests.py`（88 项，2 项 PostgreSQL 跳过）与 `tests/results.py`（48 项）在 `.venv` 下全部通过。报告中的实测数字来自该探针，SQLite 本地环境，仅用于说明机制与量级，不是性能基准。

---

## 0. 结论先行

1. **单条 JOIN 能可靠兑现的是"行聚合视图"，不是 ORM 意义上的完整对象图。** 在**多对一方向 + 完整投影**（`Tweet.select(Tweet, User).join(User)`）下，每行内的 `tweet.user` 确实是由 JOIN 列水合并通过 `__rel__` 接线的 User 实例，访问不触发 SQL；但同一个作者在不同行里是**不同的 Python 对象**（`==` 为真、`is` 为假），且 JOIN 不会填充标准的一对多集合描述符。
2. **在一对多方向上，JOIN 的结果基数是 SQL 行数而不是父对象数。** `User.select(User, Tweet).join(Tweet)` 对每个用户的每条推文产出一个**全新的 User 根实例**：3 条推文的 alice 出现 3 次。挂载推文的属性是单数名 `user.tweet`（取自目标模型的 `_meta.name`），而调用方习惯的 `user.tweets` 是 `BackrefAccessor`——**每次访问都返回一个全新的 `ModelSelect` 查询**（`peewee.py:5566-5572`），JOIN 水化出的子对象与它互不相干。顺着标准集合访问，重复的父行各自再发查询，实测 100 用户×10 推文的扇出场景下多出 **1000 条 SQL**。
3. **空关联和部分投影不会报错，但会制造"看起来有值/看起来已加载"的假象。** `LEFT OUTER JOIN` 的缺失侧被折叠为 `None`；外键边会写入 `__rel__[name] = None` 的"已验证缺失"标记以抑制懒加载（`peewee.py:9241-9243`），而回引方向的单数属性只是普通实例属性。部分投影时未选列在 `__data__` 中缺席，标量访问静默返回 `None`（与 SQL NULL 无法区分）；未选主键会使 `_pk is None`，进而让 `__eq__`/`__hash__`、`save()`、删除和懒加载键查找全部偏离预期。
4. **预取/`Load` 用 k+1 条查询（k 个关系节点）换一张身份闭合的对象图**：每个父实例只出现一次（除非父查询自身被 JOIN 扇出），每个子行只水化一次，桶装配写入 `__rel__` 与集合列表，双向引用指向同一批实例，之后属性访问零 SQL。代价不只是多几条语句：还有往返延迟、父键子查询被数据库重算（WHERE/JOIN 策略）或绑定参数上限（MATERIALIZE）、以及"加载时刻快照"的可见性语义。
5. **选型不应只数 SQL 条数**：一条扇出笛卡尔 JOIN（1 条 SQL）在传输量、水化对象数和后续 N+1 上可能远贵于 2~3 条按外键索引的预取查询；而预取图在长生命周期对象上是**快照**，不会随数据库变化更新，同一 query 对象重复迭代还复用同一批实例。选择的本质是在**往返次数、数据放大、身份复用范围、可见性时点**之间做权衡（见第 4、5 节）。

**速查决策表**：

| 应用场景 | 推荐方式 | 关键理由 |
|---|---|---|
| 推文列表 + 作者名（多对一，逐行只读） | 单条 JOIN，投影所需列且**带上 User 主键** | 1 次往返，边被描述符接线，`tweet.user.username` 零查询 |
| 跨表过滤/排序/聚合（related 列 WHERE/GROUP BY） | JOIN（常与加载组合） | 过滤必须在 SQL 层完成；JOIN 是过滤手段 |
| 用户列表 + 每人全部推文（一对多对象图） | `with_related(Load(User.tweets))`，新代码首选；旧代码 `prefetch` | 父行不重复、集合是缓存列表、身份闭合、空关联为 `[]` |
| 多层图（User→Tweet→Favorite）或多分支 | `Load(...).then(...)` / 多个 `Load` | 每关系一条查询，避免多分支 JOIN 的笛卡尔积 |
| API/模板只需要标量 DTO | `.dicts()` / 显式字段投影 / `.objects()` 平铺 | 不承诺对象图身份，列即数据，行为最可预测 |
| 远程高延迟库 + 单层集合、又要求 1 次往返 | JSON 聚合子查询（`json_group_array`/`json_object`） | 单语句折叠集合；返回 JSON 而非模型图 |
| 父查询本身 JOIN 扇出后还要装关系 | 先让父查询去重（DISTINCT/GROUP BY/子查询收敛），再 `with_related` | 否则重复父实例各自带桶，反向指针会偏向最后一个副本（实测 P13） |

---

## 1. 两条加载路径的实现事实

### 1.1 单条 JOIN：游标行 → `ModelCursorWrapper` 的逐行新建与连线

`Model.select(...)` 构造 `ModelSelect`，默认行类型是 `ROW.MODEL`（`peewee.py:8293`）。执行时 `_ModelQueryHelper._get_cursor_wrapper` 分派到 `ModelSelect._get_model_cursor_wrapper`（`peewee.py:8309-8324`、`8677-8682`）：

```python
if len(self._from_list) == 1 and not self._joins:
    return ModelObjectCursorWrapper(cursor, self.model, self._returning, self.model)
return ModelCursorWrapper(cursor, self.model, self._returning,
                          self._from_list, self._joins)
```

- **无 JOIN 的单表查询**走 `ModelObjectCursorWrapper`：每行用 `constructor(__no_default__=1, **result)` 构造一个根模型实例并清空 dirty（`peewee.py:9060-9068`）。每行恰好一个实例，实例之间没有任何身份映射。
- **带 JOIN 的查询**走 `ModelCursorWrapper`，这是报告的核心。它在 `initialize()` 中：
  1. 遍历 JOIN 图，为每个参与来源（根模型 + 每个 join 目标）建立构造器表 `key_to_constructor` 和边表 `src_to_dest = (src, attr, dest, is_dict, is_outer, is_fk)`（`peewee.py:9084-9117`）；
  2. 把每个 SELECT 列映射回它所属的模型来源 `column_keys`（`peewee.py:9127-9148`）；
  3. 计算 JOIN 可达性，并**裁掉投影完全未覆盖的 join 分支**（`peewee.py:9176-9184`，注释原文：*"When a join branch is unselected, don't mark it as missing, or lazy FK resolution will break."*）。

  `process_row()` 对**每一条 SQL 行**（`peewee.py:9186-9251`）：

  ```python
  objects = {}
  for key, constructor, _is_model in self._constructor_list:
      if _is_model:
          objects[key] = constructor(__no_default__=True)   # 每个来源每行一个新实例
  ...
  for idx, key, column, converter in self._row_spec:       # 逐列 setattr  hydration
      ...
  for (src, attr, dest, is_dict, is_outer, is_fk) in self.src_to_dest:
      ...
      if dest not in set_keys and not assign:
          if is_outer:
              joined_instance = None                        # 外连接缺失侧 → None
          else:
              continue                                      # 内连接空分支 → 不接线
      ...
      elif is_fk and joined_instance is None:
          instance.__rel__[attr] = None                     # 已验证缺失标记
      else:
          setattr(instance, attr, joined_instance)         # 走描述符或普通实例属性
  ...
  return objects[self.model]                                # 只返回根来源实例
  ```

  三个决定性事实：

  - **没有去重、没有身份映射、没有"父对象缓存"**：SQL 输出多少行，就返回多少个根实例；每个 JOIN 来源在每行都重新 `__no_default__=True` 构造（`peewee.py:9189-9192`）。
  - **连线属性名由 join 规范化决定**（`_normalize_join`，`peewee.py:8506-8578`）：多对一（源模型持有 FK）时 `attr = fk_field.name`（如 `user`，`peewee.py:8555-8557`）；一对多回引（FK 在目标表）时 `attr = dest_model._meta.name`，而 `Metadata.name = model.__name__.lower()`（`peewee.py:7301`、`8558-8559`），即 `User → Tweet` 挂到 **`user.tweet`（单数）**，不是 `user.tweets`。
  - **接线是否进入关系缓存取决于边是否对应 FK 描述符**。`ForeignKeyAccessor.__set__` 收到模型实例时会同时写 `__data__[fk名] = 关联主键` 和 `__rel__[name] = 实例`（`peewee.py:5544-5547`）；而回引边的 `attr='tweet'` 在 User 类上没有同名描述符（类上只有 `tweets` 这个 `BackrefAccessor`），`Model` 本身也没有定义 `__setattr__`，于是 `user.tweet = tweet实例` 只是落在 `user.__dict__['tweet']` 的普通属性。

### 1.2 关系描述符的三层缓存语义

后续属性访问会不会发 SQL，取决于命中哪一层：

| 访问形态 | 实现 | 行为 |
|---|---|---|
| 普通字段 `t.content` | `FieldAccessor.__get__`（`peewee.py:5510-5516`） | 读 `instance.__data__[name]`；键不存在时 `except KeyError: return`（**静默 None，不查库**） |
| 前向 FK `tweet.user` | `ForeignKeyAccessor.get_rel_instance`（`peewee.py:5528-5542`） | `__rel__` 有缓存（含 `None` 标记）就直接返回；否则若 `lazy_load=True` 执行 `rel_model.get(...)` 并写入 `__rel__`；非空 FK 且值为 None 时抛 `DoesNotExist` |
| 反向集合 `user.tweets` | `BackrefAccessor.__get__`（`peewee.py:5566-5572`） | 实例访问时**每次 new 一个** `Tweet.select().where(Tweet.user == user.id)` 查询对象；**自身从不缓存列表**。只有当装载器用 `setattr(user, 'tweets', list)` 在实例 `__dict__` 里放了列表（非数据描述符被实例字典遮蔽），才返回缓存列表 |

`ForeignKeyField.bind` 还决定了默认命名：FK 列默认为 `<字段名>_id`（`peewee.py:6667-6668`），默认回引名是**声明 FK 的模型**的 `<meta.name>_set`（如 `tweet_set`，`peewee.py:6693-6700`）；显式 `backref='tweets'` 后类上安装的是 `BackrefAccessor`。

### 1.3 分开加载：`prefetch` 与 `with_related(Load)`

**旧版 `prefetch(sq, *subqueries)`**（`peewee.py:9389-9421`）：

1. `prefetch_add_subquery`（`peewee.py:9341-9386`）按模型间 FK/回引把每个子查询用 `_relate`（`peewee.py:9332-9338`）限制到父键：`WHERE` 策略生成 `child.fk IN (SELECT parent.key ...)`；`JOIN` 策略把父查询当派生表 JOIN（`_join_parent_keys` 会对父键去重、多 FK 时加 DISTINCT，`peewee.py:9316-9329`）。
2. 按依赖逆序迭代各查询，`PrefetchQuery.store_instance` 把每行按 `(field, 键值)` 存入 `id_map`（`peewee.py:9292-9299`）；再对父实例 `populate_instance`（`peewee.py:9272-9290`）：回引方向挂列表并把每个子的 `__rel__[fk]` 指回父；前向方向把共享父实例挂到子的 `__rel__`，并 `setattr(parent, field.backref, 列表)`。
3. 最后 `return list(pq.query)`（`peewee.py:9421`）——根查询在装配循环中已迭代过一次，其 `CursorWrapper.row_cache` 缓存了根实例，返回的列表与调用方再次迭代 query 得到的是**同一批对象**（实测 P9：`q[0] is users[0]`）。

**新版 `ModelSelect.with_related(*Load)`**（`peewee.py:8395-8399`）+ `Load`（`peewee.py:9450-9583`）：

- 钩子在 `BaseModelSelect._execute` 中：首次执行且存在 `_load_tree` 且行类型是模型时，先 `_load_related(list(cursor_wrapper), self, self._load_tree, ...)`（`peewee.py:8378-8384`）。即**先物化全部父实例，再走树**；这也是 `iterator()` 在有 load tree 时直接报错的原因（`peewee.py:8386-8390`）——流式接口与桶装配不兼容。
- `Load._run` 每个关系节点执行**一条**子查询，然后 `_bucket`（`peewee.py:9424-9447`）直接按原始 FK 值分桶，写 `__rel__` 和回引列表，跳过描述符与 dirty 跟踪；`Load.then` 递归处理子层（`_load_related`，`peewee.py:9586-9595`），所以 `User→Tweet→Favorite` 是 3 条 SQL（实测 P14）。
- 三种键关联策略（`Load._link_children/_link_parent`，`peewee.py:9499-9519`）：`WHERE`（默认，父查询作为子查询嵌入并由数据库重算）、`JOIN`（派生表连接）、`MATERIALIZE`（取内存中父键发字面量 `IN` 列表，`test_materialize` 断言参数正是父主键；`prefetch()` 显式拒绝 MATERIALIZE，`peewee.py:9395-9398`）。`per_parent=n` 用窗口函数做每父 Top-N（`peewee.py:9551-9583`）。

两条 API 的装配语义同源（都是"每表一查 + Python 分桶"），`with_related` 是可嵌套、可定制关系查询的新形态，`prefetch` 是扁平的向后兼容 API（文档 `docs/peewee/relationships.rst:985-987,1211-1254`）。

---

## 2. 三种关键情形的实测分析

> 下文 P1–P18 对应 `_identity_scratch/probe.py` 的编号场景；SQL 均由 query hook 记录。

### 2.1 空关联：NULL 行、无匹配与空集合的四种不同语义

"关联为空"在实现里至少有四种情况，对访问和查询的影响完全不同：

**(a) INNER JOIN 且无匹配——父行直接消失。**
`User.select(User, Tweet).join(Tweet)` 是内连接，没有推文的 carol 不产生任何行（P4 只有 alice/bob 的 4 行）。调用方若用"JOIN 结果"代表"全部用户"，会静默丢父行。要保留无关联父行必须 `LEFT OUTER JOIN`（文档 `docs/peewee/relationships.rst:313-334` 的计数示例同理）。

**(b) LEFT OUTER JOIN 缺失侧——空实例被抑制，单数属性为 `None`。**
P5：`User.select(User, Tweet).left_outer_join(Tweet)` 产出 5 行，carol 对应一行中 Tweet 各列全 NULL。`ModelCursorWrapper` 发现目标来源没有任何列被 set（`dest not in set_keys`）且下游也无投影命中，就在外连接下把 `joined_instance` 置 `None`（`peewee.py:9223-9232`），最终 `carol.__dict__['tweet'] is None`。此时：

- 访问 `carol.tweet` 得到 `None`，**0 额外查询**（普通实例属性）；
- 但访问标准集合 `carol.tweets` 仍走 `BackrefAccessor`，**当场执行一条 `SELECT ... WHERE user_id = 3`**，迭代得到 `[]`（P5 实测 1 条查询）。JOIN 并没有把"空集合"写进 `carol.tweets`。

**(c) 前向外键 LEFT JOIN、父行缺失或 FK 为 NULL——`__rel__` 里的"已验证缺失"标记。**
P6 构造了 `user_id=999`（父表无此行）和 `user_id=NULL` 两条 Tweet，执行 `Tweet.select(Tweet, User).left_outer_join(User)`：

```
tweet=orphan-user-999  __data__[user]=999   __rel__[user]=None
tweet=null-user        __data__[user]=None  __rel__[user]=None
访问 t.user -> 两者均返回 None；访问阶段查询数 = 0
```

这正是 `peewee.py:9241-9243` 的设计：`None in __rel__` 表示"JOIN 已验证该关联不存在，FK 原始值仍保留在 `__data__`"。`ForeignKeyAccessor.get_rel_instance` 看到 `name in instance.__rel__` 就跳过懒加载（`peewee.py:5530-5534`），所以**不会**像单表查询那样抛 `User.DoesNotExist`。

对照组 P6b：同样的孤儿 Tweet 走**单表** `Tweet.get(...)`（无 JOIN 标记），访问 `tweet.user` 触发 `User.get(User.id == 999)` 并抛 `User.DoesNotExist`（查询确实发出，hook 记录）；可空 FK 为 NULL 时则直接返回 `None`。

**(d) 预取/Load 的空关联——缓存的空列表，以及"过滤视图不等于真实缺失"。**
P10：`User.select().with_related(Load(User.tweets))` 对 carol 装配 `carol.tweets == []`，且该列表直接放在实例 `__dict__`，之后访问 0 查询；即使数据库里后来插入了 carol 的新推文，缓存列表仍是 `[]`（见 2.4/第 4 节可见性）。
但 `Load` 的关系查询可以带过滤（`Load(User.tweets, Tweet.select().where(...))`）。P12 中 alice 的预取列表只有 `alice-2/alice-3`（`alice-1` 被过滤），**这是关系查询定义的视图，不是 alice 没有该推文**。前向方向更微妙（P12b，与仓库测试 `test_forward_fk_relation_filters_parent` 一致，`tests/with_related_tests.py:250-263`）：

```python
others = User.select().where(User.username != 'alice')
q = Tweet.select().with_related(Load(Tweet.user, others))
# alice 的推文上 'user' 根本不在 t.__rel__ 中（未附加）
a1_t.user   # -> 触发 1 条懒加载，从数据库解析出真实的 alice
```

`_bucket` 对未命中的前向键**不写任何标记**（`peewee.py:9439-9447`），因此描述符的懒加载回退保留——调用方拿到的图反映 Load 查询的过滤结果，而属性级访问仍可穿透到完整数据库。这是"数据可见性"最容易被误读的一点：**预取图里的缺失有三种来源——真空、关系查询过滤、策略未覆盖——代码路径不同，后续行为也不同。**

### 2.2 部分投影：未选列的 `None`、丢失的主键与被裁剪的边

Peewee 对 `select()` 参数有两种归一化（`_normalize_model_select`，`peewee.py:8445-8456`）：传**模型类**（如 `User`）会展开为该模型全部排序字段；传**字段表达式**（如 `Tweet.content, User.username`）则按字面投影。这带来三层后果。

**第一层：未选标量列静默为 `None`。**
`_resolve_model_columns` 会把游标列映射回选中的 Field，并把 hydration 键改写成 `field.name`（`peewee.py:8957-8962`）。未出现在投影里的字段根本不进 `__data__`；`FieldAccessor.__get__` 捕获 `KeyError` 后 `return`（`peewee.py:5512-5515`）。于是部分水化实例上 `tweet.content`（若未选）读到 `None`，**与数据库里真的是 NULL 无法区分，也不会触发查询**（标量字段没有懒加载）。

**第二层：未选主键会摧毁身份与持久化语义（实测 P3）。**
文档 `docs/peewee/relationships.rst:395-404` 的示例正是部分投影：

```python
query = Tweet.select(Tweet.content, User.username).join(User)
for tweet in query:
    print(tweet.user.username, '->', tweet.content)   # 正常，1 条 SQL
```

实测该查询 SQL 只有两列 `SELECT "t1"."content", "t2"."username" ...`，但：

```
t0.__data__ keys: ['content', 'user']     # 'user' 是 FK 接线时写入的，值为 None
t0.user = <User: username='alice'>        # 通过 __rel__ 缓存可取
joined user _pk = None                    # User.id 未投影
t0._pk = None                             # Tweet.id 也未投影
t0.user == User(id=1)  -> False           # __eq__ 要求 self._pk is not None
User.get(User.id == t0.user.id) -> DoesNotExist   # t0.user.id 读到 None
```

原因在 `Model.__eq__/__hash__`（`peewee.py:8093-8100`）：相等性基于 `(类, _pk)` 且要求 pk 非 None。部分投影实例的 `_pk` 是 None（`_pk` property 走主键的 `safe_name` 取 `__data__`，`peewee.py:7961-7969`），所以它既不能与完整实例判等，也不能作为可靠的保存/删除键；`ForeignKeyAccessor.__set__` 接线时还会用关联实例的主键回写 FK 数据槽（`peewee.py:5546`），而该主键缺失，导致 `tweet.__data__['user']` 被写成 `None`（`__rel__['user']` 仍指向残缺 User，所以属性遍历照常工作）。

**第三层：投影未覆盖的 JOIN 分支会被整体裁剪。**
P7：`User.select(User.id, User.username).join(Tweet)` 只投影父列。JOIN 仍在 SQL 里（行乘法照旧，4 行），但 `initialize()` 的保留条件 `dest in selected or reachable & selected` 不满足（`peewee.py:9178-9184`），边被丢弃：结果 User 实例的 `__dict__` 里没有 `tweet`，`__rel__` 为空。调用方若接着写 `for t in u.tweets`，4 个重复 User 各发一条查询（实测 4 条）。代码注释说明裁剪是为了"不要把未选分支标记成缺失，以免破坏懒 FK 解析"——即裁剪只影响**自动连线**，不影响描述符懒加载。

**两种"有意平铺"的出口**：

- `.objects()`（`_ModelQueryHelper.objects`，`peewee.py:8300-8303`；包装器 `ModelObjectCursorWrapper`，`peewee.py:9052-9068`）把行字典直接用根模型构造。P16 实测 `Tweet.select(Tweet.content, User.username).join(User).objects()` 返回 `Tweet`，`username` 作为普通实例属性进 `__dict__`（`tweet.username == 'alice'`），`__rel__` 为空——这是"列平铺到根"，不建子图，适合只读 DTO。
- `.dicts()` 走 `ModelDictCursorWrapper`；同名列会经 `dedupe_columns` 加后缀（`peewee.py:5425-5441`），P17 中 `User.id, Tweet.id` 得到键 `['id', 'id_2']` 且值分别为 1、1——消费方必须按去重后的名字取列。

### 2.3 重复关联行：扇出、笛卡尔积与"行即对象"的身份后果

这是本报告最关键的机制差异。

**(1) 一对多 JOIN：每个子行生成一个新的父根实例。**
P4 全投影 `User.select(User, Tweet).join(Tweet)`：

```
SQL 行数 = 4（alice×3 + bob×1），查询数 = 1
user=alice pk=1 id(obj)=...21216 | u.tweet='alice-1' | __rel__={}
user=alice pk=1 id(obj)=...21408 | u.tweet='alice-2' | __rel__={}
user=alice pk=1 id(obj)=...22368 | u.tweet='alice-3' | __rel__={}
user=bob   pk=2 id(obj)=...22800 | u.tweet='bob-1'  | __rel__={}
```

三个 alice 副本：`is` 全为 False、`==` 全为 True、`hash` 相同（完整主键下 `__hash__ = hash((User, 1))`）。每个副本只携带**本行那一个**推文在单数属性 `u.tweet` 上；该推文对象与之后 `list(u.tweets)` 懒加载出的推文**不是同一批实例**（P4 实测 `any(t is joined_child ...)` 为 False，按 pk 判等则为 True）。

**(2) 标准集合访问把扇出代价放大成 N+1，而且每次访问都是新查询。**
对 3 个 alice 副本分别 `list(u.tweets)` → 3 条完全相同的 SQL（P4）；对同一个副本连续访问两次 `u.tweets` 并迭代 → 2 条 SQL（`BackrefAccessor` 无缓存，`peewee.py:5569-5571`）。P7 父列投影场景同样是"4 个重复根 × 1 条集合查询 = 4"。规模实验 P15（100 用户×10 推文）：JOIN 物化 1000 个重复 User 根后，逐根遍历 `u.ts` 产生 **1000 条额外查询，本地 SQLite 耗时 116.6 ms**；而预取图做同样遍历是 **0 条查询**。在远程数据库上，这 1000 次往返的延迟代价才是主项。

**(3) 仅用于过滤的 JOIN 也会重复父行。**
`User.select().join(Tweet).where(...)` 默认投影只有 User 列，JOIN 通常只是为了在 SQL 层过滤"有推文/满足条件的用户"，但 `ModelCursorWrapper` 仍按 JOIN 行返回根——有 N 条匹配推文的用户出现 N 次。仓库测试 `test_join_strategy_parent_fanout`（`tests/with_related_tests.py:126-147`）把这一行为显式固定：`User.select(User.id, User.username).join(Tweet)` 得到 5 行（huey 3 次、mickey 2 次）。需要唯一父行必须自己加 `.distinct()` / `group_by` 或收敛子查询。

**(4) 两个一对多分支 = 笛卡尔积。**
P8：`User.select(User, Tweet, Note).join(Tweet).switch(User).join(Note)`（alice 3 推文×1 备注、bob 1 推文×2 备注）产出 5 行笛卡尔组合，每行一个全新 User、一个 Tweet、一个 Note，挂载在 `u.tweet` / `u.note` 单数属性上。数据库还要执行笛卡尔连接，传输和水化量随分支乘积增长；三表链式 `User→Tweet→Favorite` 若都以回引方向 JOIN 并全投影，放大更严重。

**(5) 应用层去重能靠 `__eq__` 收敛，但会丢掉行内关联且 dirty 独立。**
P18：把 3 个 alice 副本放进 `set()` 会因 pk 相等/同哈希坍缩成 1 个（保留第一个）；但用 `id(u)` 做键的映射保留 3 个身份。修改 `alice_dups[0].username` 只标记该实例 dirty（`{'username'}`），另外两个副本 `_dirty` 仍为空——它们是**各自独立的持久化单元**，对任一副本 `save()` 都是按同一主键 UPDATE，若副本携带的投影字段不同（部分投影），还可能互相覆盖。文档对此的判断是"在应用代码里去重既笨拙又容易出错"（`docs/peewee/relationships.rst:975-979`）。

**(6) 预取/Load 遇到"已扇出的父查询"时的身份边界（P13，重要反例）。**
`with_related` 并不自动去重父行。P13 用扇出父查询 `User.select(User.id, User.username).join(Tweet).where(Tweet.content.in_(['alice-1','alice-2']))` 加 `Load(User.tweets)`，得到两个不同的 alice 实例 `u0/u1`。`_bucket` 按主键分桶时，两个父拿到的是**同一个桶列表对象**（`u0.tweets is u1.tweets == True`，内容是 alice 的全部 3 条推文——父键子查询重算时带了 JOIN/WHERE，但键是 `user.id`，IN 重复键不影响子查询结果）；而 `_bucket` 中 `for inst in rel: inst.__rel__[name] = parent` 按父循环覆盖（`peewee.py:9436-9437`），子推文的反向指针最终全部指向**最后一个父副本 u1**（实测 `t.user is u1` 为真、`t.user is u0` 为假）。也就是说，桶装配**隐含"父实例唯一"假设**；父查询扇出时，列表共享但双向身份闭合偏向最后一个副本。仓库测试 `test_duplicate_parent_rows_hydrated`（`tests/with_related_tests.py:265-278`）只断言内容与"每个副本各有自己的 backref list"（实际是同一 list 对象被实例字典分别遮蔽），未断言 `is` 身份——应用若依赖 `tweet.user is user_row` 就会踩到。

**(7) 对照：干净父查询上的加载器给出完整身份复用。**
P9/P10/P11/P14 实测：

- `prefetch(User.select(), Tweet.select())`：3 个 User、3+1 条 Tweet，2 条 SQL；`alice.tweets[0].user is alice`（双向闭合）；alice 的 3 条推文共享同一个 User 实例（`len({id(t.__rel__['user']) ...}) == 1`）；访问阶段 0 查询。
- `with_related(Load(Tweet.user))`：5 条有效 Tweet 共享 alice/bob 两个 User 实例（多对一方向的对象复用正是 JOIN 路径做不到的）。
- `Load(User.tweets).then(Load(Tweet.favorites))`：3 条 SQL，`fav.tweet is t` 逐层闭合。

另外，P1 证明**跨查询没有一级身份映射**：两次 `User.get(username='alice')` 得到 `is False` 但 `== True`。加载器提供的复用范围仅限"同一次加载装配出的图"；JOIN 路径的复用范围仅限"同一 SQL 行内被边接线的对象"以及同一 query 对象 `row_cache` 的重复迭代（P2/P10 验证 `list(q)[0] is rows[0]`——`BaseQuery._execute` 会 memoize `_cursor_wrapper`，`peewee.py:2209-2213`，而 `clone()` 才重置它，`peewee.py:2152-2155`）。

### 2.4 影响汇总：属性访问、额外查询、实例身份

| 访问/使用方式 | 单条 JOIN 全投影（多对一） | 单条 JOIN（一对多扇出） | 部分投影 JOIN | `prefetch` / `with_related` |
|---|---|---|---|---|
| 命中边的关系属性 | 0 SQL，`__rel__` 接线 | 单数 `u.tweet` 0 SQL（行内子对象）；标准 `u.tweets` **每次访问 1 SQL** | 边仍可接线（如 `t.user.username`）0 SQL，但对象残缺 | 0 SQL，返回缓存列表/`__rel__` |
| 未投影标量列 | 已投影则正常 | 同左 | 静默 `None`，与 NULL 不可区分 | 取决于各关系查询自己的投影；默认全字段 |
| 空关联 | INNER：父行消失；LEFT：单数属性 `None` + FK 缺失标记 | 同左；集合属性仍懒查 | 边可能被裁剪 | 回引→缓存 `[]`；前向未命中→不附加，保留懒加载回退 |
| 同主键对象身份 | 跨行**不同实例**（`==` 同、`is` 异） | 每 SQL 行一个根；重复父副本 | PK 缺失时 `==` 也为 False | 图内同一行一个实例，双向 `is` 闭合（扇出父查询除外，见 2.3(6)） |
| 重复迭代同一 query | 复用 `row_cache` 同批实例 | 同左（但重复行仍在） | 同左 | 同左；加载只在首次执行跑一次 |
| `save()`/删除/脏跟踪 | 实例独立 dirty；按 PK UPDATE | 每个副本独立；重复保存同一行 | 残缺 PK 下危险 | 加载实例 dirty 已清空（`peewee.py:9248-9249`、`9065`），可安全跟踪 |
| 数据时点 | 单语句快照，行内列同一时刻 | 同左 | 同左 | 多条语句；WHERE/JOIN 策略的父键子查询在子语句执行时由 DB 重算；MATERIALIZE 用内存键；装配结果是加载时刻快照（见第 4 节） |

---

## 3. 单条 JOIN 能否兑现调用方对"完整对象图"的期待？

不能一概而论，取决于调用方所谓"完整对象图"是哪一种期待。把它拆成四种契约：

**契约 A："给我每行的多表标量数据"（报表、列表 DTO、序列化）。**
JOIN 完全兑现，且是最优解之一：一条 SQL、无 N+1、数据库完成连接与过滤。配合显式投影、`.dicts()`/`.objects()` 或 `attr=` 命名（`docs/peewee/relationships.rst:430-441`），行为确定。前提是调用方按"行"而不是"图"消费——不要假设跨行身份。

**契约 B："子对象上的前向 FK 是完整、可用、零查询的关联模型"（`tweet.user`）。**
方向为多对一、且 `select` 同时包含两边的**完整模型**（或至少包含关联所需 FK 与被引用主键/字段）时，JOIN 兑现：边对应 FK 描述符，`ForeignKeyAccessor.__set__` 把 JOIN 实例写入 `__rel__`（P2），访问零 SQL，外连接缺失还有 `None` 标记。但两个保留意见：

- 身份是**行局部**的：同一作者的 N 条推文产生 N 个 User 实例，`t1.user is t2.user` 为假（P2）。若调用方期待"同一作者 = 同一对象"并据此做缓存、身份键、变更合并，JOIN 不兑现。
- 部分投影下对象是残缺的（2.2 第二层）：导航到已选列可以，依赖主键/判等/持久化不行。文档示例（只选 `content, username`）适合"只打印用户名"，不适合把 `tweet.user` 当完整实体传递。

**契约 C："给我每个父对象及其完整子集合"（`user.tweets` 是该用户全部推文的列表）。**
单条 JOIN **不兑现**：

1. 基数错位：结果行数 = 父×子的连接行数，迭代出来的根是"行副本"而非父对象（P4/P7）；
2. 集合未重建：JOIN 只把本行的一个子挂到单数属性 `user.tweet`，标准 `user.tweets` 描述符仍是每次查库的 Query（`peewee.py:5566-5572`）；
3. 空集合语义缺失：无推文的父在 INNER 下消失、LEFT 下只有单数 `None`，没有 `[]`；
4. 去重责任转嫁应用，而 PK 相等性让 `set` 去重看似可行却只保留一个行副本及其单行子对象（P18）。

这正是 Peewee 文档把一对多方向指向 eager loading 的原因（`docs/peewee/relationships.rst:257-265, 975-987, 1256-1270`）。

**契约 D："多层、多分支、双向闭合、可复用可保存的领域对象图"。**
单条 JOIN 不仅不兑现，还会因分支乘积产生笛卡尔放大（P8）和海量行局部实例；应使用 `with_related(Load(...).then(...))` 或 `prefetch` 树。若外层查询为过滤而自带 JOIN 导致父行扇出，需先收敛父集合（2.3(6)、第 5 节）。

**总判断**：单条 JOIN 是一个优秀的**关系型行还原器**（尤其多对一与跨表过滤），但不是对象图装配器。"一条 JOIN 拿回完整对象图"只有在**图的形状与 SQL 结果行同构**（每个根行恰好对应一条关联边、不需要集合折叠、不要求跨行身份复用）时成立；一旦出现一对多集合、空集合、多层/多分支或身份闭合要求，就必须交给预取/Load（或显式 JSON 聚合）。

---

## 4. 代价比较：关系预取 vs 平铺 JOIN 结果

SQL 条数只是最表层的代价。两种方式在七个维度上的成本结构不同。

### 4.1 维度对照

| 维度 | 单条 JOIN（平铺结果） | 预取 / `with_related`（分表加载 + 桶装配） |
|---|---|---|
| 语句/往返 | 1 条 SQL、1 次往返；但若调用方继续走标准集合/未接线 FK，退化 1+N | k+1 条 SQL（k 个 Load/关系节点；无父行时 `_load_related` 直接返回，`peewee.py:9588-9589`）；每层每关系一条，与行数无关 |
| 数据传输 | 子行重复携带父表列；多分支时笛卡尔重复全部列。P8 五行×九列即 45 个值位，而分表不重复 | 每表只传自己的列；子查询可只投影需要的字段（自定义 `Load(query=...)`）；WHERE 策略的父键子查询只取键列 |
| 数据库执行 | 连接/笛卡尔/排序/聚合在库内完成；扇出大时临时表与 CPU 随乘积增长；但可利用连接索引、可在 SQL 内 `GROUP BY`/过滤 | 子查询是简单的 FK `IN`/派生表连接，通常走 FK 索引；WHERE/JOIN 策略把父查询嵌入子语句（可能带父查询的 JOIN/ORDER BY，见 P9/P10 实测 SQL 中 `IN (SELECT ... ORDER BY ...)`），由优化器重算；MATERIALIZE 发字面量 IN |
| Python 水化 | `ModelCursorWrapper` 对**每个 SQL 行的每个来源** new 一个模型（`peewee.py:9189-9192`），扇出 1000 行就是 2000 个实例；未选中的 join 来源也会分配空对象 | 每张表的行水化一次（P15：100 User + 1000 Tweet = 1100 实例 vs JOIN 的 2000）；桶装配是 O(总行数) 的字典分组 |
| 内存与缓存 | `CursorWrapper.row_cache` 缓存全部根结果（`peewee.py:5400-5403`），行内子对象经根可达；重复父副本长期共存 | 返回父列表 + 图内所有子实例；桶列表与 `__rel__` 互相引用；同样被 query wrapper 缓存 |
| 身份复用 | 仅行内边接线；跨行同主键是不同对象；无身份映射（P1/P2） | 同一次装配内共享：兄弟子对象共享同一父实例、双向 `is` 闭合（P9–P14）；但范围限于本次图，跨查询仍无映射 |
| 后续访问成本 | 命中接线边 0 SQL；标准回引集合/未接线 FK 每次访问可能 1 SQL 且无缓存（`BackrefAccessor`） | 装配后全部走 `__rel__`/实例字典列表，0 SQL（实测访问阶段计数为 0）；除非关系查询过滤导致未附加而走懒回退 |
| 一致性/可见性 | 单语句 = 单一快照，行内各列同时点 | 多语句：见 4.3；装配结果是快照，插入/更新不会反映到已加载列表（P10） |

### 4.2 实测量级（SQLite 内存库，100 用户 × 10 推文）

`_identity_scratch/probe.py` P15（同一脚本内先建 `db2`，query hook 计数）：

```
JOIN  : SQL=1  root objects=1000 (+1000 child objs)  time=5.2ms
PREFET: SQL=2  root objects=100  child objects=1000    time=5.2ms
JOIN-fanned roots then canonical u.ts per root: +1000 queries in 116.6ms
PREFETCH graph attribute sweep: +0 queries in 0.0ms
```

读法（不要把 5.2ms 当性能结论）：

- **两条路径物化本身在本地小库上耗时相当**，但 JOIN 多分配 900 个重复 User 对象、多传输 1000 份重复父列；规模拉大（宽行、多分支）后差距在传输和 GC。
- 真正的断层在**属性访问阶段**：JOIN 扇出结果与标准关系描述符组合时，查询数从 1 变成 1+扇出行数；预取图把这部分成本在装配期一次性付清（2 条），访问期为零。
- 在网络数据库（典型 RTT 0.5–5 ms）上，1000 次额外查询是数百毫秒到数秒的往返延迟，且连接池占用时间更长——这是"SQL 条数"统计最容易掩盖的代价。
- 反过来，**简单多对一列表**（如 500 条推文各带作者）用 JOIN 是 1 条语句、500 行无扇出；用 Load 是 2 条语句。JOIN 在往返和总工作量上都更优，且 `tweet.user` 已接线。

### 4.3 数据可见性：两种加载的时点语义不同

这是选型报告必须讲清、而"数 SQL"讲不出的部分。

1. **JOIN 是一条语句**：所有列来自同一查询快照（取决于数据库隔离级别），不存在"父行和子行来自不同时刻"的问题；但它还原出的行局部对象不提供跨对象复用，调用方拿到的是该快照的行投影。
2. **WHERE/JOIN 策略的预取是"两次评估父查询"**：父实例来自父查询第一次执行的物化；子查询通过 `_parent_keys(parent_query, key)` 把**父查询本身渲染成子查询**嵌入 `IN`/JOIN（`peewee.py:9302-9313, 9332-9338, 9506-9509`），子语句执行时数据库按当时数据重算父键。P9/P10 记录的子 SQL 清楚可见 `IN (SELECT "t2"."id" FROM "user" AS "t2" ORDER BY "t2"."id")`。在请求级短事务/只读场景这完全等价；但在读已提交且有并发写入时，**内存中的父实例集合与子查询重算出的键可能来自两个时点**，装配出的图是混合快照。
3. **MATERIALIZE 策略消除重算**：子查询用 `Load._distinct(parents, key-getter)` 从已物化父实例取键，发字面量 `IN (?, ?, ...)`（`peewee.py:9489-9505, 9511-9519`；`tests/with_related_tests.py:201-236` 断言参数即父主键），子集合与内存父集合严格对应；代价是每个键一个绑定参数，受后端参数上限约束（大父集合需分批或改用 WHERE/JOIN）。
4. **加载结果是显式快照且被 query 对象缓存**：P10 在 Load 完成后插入一条 carol 推文，`carol.tweets` 仍是 `[]`，而新建的 `User.get(...).tweets` 查询能看到新行。同一 query 对象重复迭代返回 `row_cache` 中的同一批实例（P2/P10），`BaseQuery._execute` 在 `_cursor_wrapper` 已存在时直接复用、**不会重跑 SQL**（`peewee.py:2209-2213`）；要刷新需新建查询或对 clone 执行（`clone()` 会清空 wrapper，`peewee.py:2152-2155`；`ModelSelect.get` 也是手动 clone 并置空 wrapper，`peewee.py:8401-8405`）。
5. **身份复用本身就是可见性的另一面**：加载器把同一实例挂到多个导航路径上，一处修改对图内所有引用可见（这是对象图的预期），但也意味着脏状态、缓存与快照语义在实例生命周期内持续；JOIN 行副本之间互不共享，一处修改不会反映到同主键的其他副本（P18）。

### 4.4 什么时候"多几条 SQL"反而更省

- 一对多扇出大、调用方要遍历集合：预取把 O(父×子) 的连接行压缩为 O(父)+O(子) 的传输与对象，且消除访问期 N+1。
- 多分支/多层：k 条定点查询 vs 分支乘积笛卡尔 JOIN（数据库执行 + 传输 + 水化三重放大）。
- 需要每关系独立过滤/排序/限量：`Load(query=...)`、`per_parent` 让每条关系查询保持简单；JOIN 里加这些条件会污染主查询基数（`per_parent` 甚至必须用窗口 CTE 才能正确折叠，`peewee.py:9551-9583`）。
- 数据库远程、网络延迟高、且关系形状是单层多对一：JOIN 的 1 次往返通常最优；若坚持要集合图又想压到 1 次往返，可用文档给出的 JSON 聚合单查询（`docs/peewee/relationships.rst:1157-1198`），但产物是 JSON 标量列，需要应用自行反序列化，不获得模型身份与懒导航。

---

## 5. 给应用的加载方式建议

### 5.1 处方

1. **列表/报表/API 序列化的多对一读取**：用 JOIN，但投影要"够完整"。
   - 推荐 `Tweet.select(Tweet, User).join(User)`（模型类展开全字段）或显式列出 `Tweet` 全部列 + `User.id` 与所需列；**务必让被导航关联的主键在投影中**，否则得到 P3 式残缺对象。
   - 若消费方只取标量，优先 `.dicts()`/`.objects()` 并在边界转 DTO；不要把 JOIN 根实例交给依赖 `is`/`__rel__` 闭合的领域逻辑。
   - 需要自定义挂载名用 `.join(User, attr='author')`（`peewee.py:8509-8512, 8555-8564`），避免与 FK 对象 ID 名冲突。

2. **一对多集合、多层图、需要身份闭合与后续保存**：默认 `with_related`。
   ```python
   # 2 条 SQL：用户 + 每用户全部推文；空用户得到 []
   users = (User.select().order_by(User.username)
            .with_related(Load(User.tweets)))
   for u in users:
       for t in u.tweets:          # 缓存列表，0 额外查询
           ...
   # 三层：3 条 SQL，身份双向闭合
   q = User.select().with_related(
       Load(User.tweets).then(Load(Tweet.favorites)))
   # 多分支：多个 Load
   q = User.select().with_related(Load(User.tweets), Load(User.notes))
   # 关系子集：自定义查询 / 每父 Top-N
   Load(User.tweets, Tweet.select().where(...).order_by(...))
   Load(User.tweets, Tweet.select().order_by(Tweet.ts.desc()), per_parent=2)
   ```
   维护旧代码或需要扁平 `prefetch` 列表时继续用 `User.select().prefetch(Tweet)` / `prefetch(...)`，语义等价（`docs/peewee/relationships.rst:1211-1254`）。

3. **父查询需要跨表过滤**：把 JOIN 留在父查询的 WHERE 路径上，加载交给 Load。
   ```python
   parent = (User.select()
             .join(Tweet)              # 仅用于过滤/排序
             .where(Tweet.content == 'meow')
             .distinct())              # 关键：收敛扇出的父行
   q = parent.with_related(Load(User.tweets))
   ```
   若不能去重（例如需要保留 join 行维度），就把结果当作**行流**消费，不要假设 `u.tweets[0].user is u`（P13）；更稳妥的做法是把过滤改写为 `EXISTS`/子查询条件或把过滤放进 `Load` 的关系查询，使父查询保持一父一行。

4. **空关联的显式处理**：
   - 统计/报表要保留无关联父行：`LEFT OUTER JOIN` + 聚合 `COUNT`/`COALESCE`（文档示例），不要依赖 ORM 装配空集合。
   - 业务对象图要空集合：用 Load/prefetch（缓存 `[]`）。
   - 前向可空 FK：信任 JOIN 的 `__rel__ = None` 标记；对 Load 未附加的键，若关系查询是过滤过的，不要把"未附加"当"不存在"——描述符会懒加载回退；需要严格视图时用未过滤的关系查询或 `MATERIALIZE` 策略。

5. **可见性与生命周期**：
   - 请求作用域内、读模型一次性消费：JOIN 与 Load 都安全，默认 `WHERE` 策略即可。
   - 长生命周期/缓存的查询结果：明确它们是加载快照；需要新鲜数据时重建 query（不要依赖重复迭代同一 query）。
   - 多语句加载运行在事务中可获得一致快照；在自动提交 + 并发写的关键路径上，用事务包裹，或改用单条 JOIN / JSON 聚合。
   - 大父集合 + `MATERIALIZE` 注意绑定参数上限；超大图用分批（`paginate`）或 `per_parent`/关系过滤控制规模；注意 `with_related` 与 `iterator()` 不兼容，超大结果集的流式场景应自行分批查询。

6. **身份与复用的纪律**：
   - 不要用 `is` 判断 JOIN 跨行的同主键模型；需要身份去重时知道 `set`/字典键走 `__eq__`+`__hash__`（pk），但去重幸存者只携带它自己那一行的关联。
   - 需要"同一作者对象在整个响应中唯一"时，用加载器图，或在应用层建 identity map（Peewee 不提供跨查询身份映射，P1）。
   - 对部分投影实例避免 `save()`/`delete_instance()`/以其 pk 发起懒关系；持久化前重新 `get` 完整实例。

### 5.2 反模式清单（均由本报告实测或代码路径支持）

- ❌ `for u in User.select().join(Tweet): for t in u.tweets: ...` —— 扇出重复父行 × 每根一条集合查询（P4/P7/P15）。
- ❌ 把 `User.select(User.id, User.username).join(Tweet)` 的结果当"用户列表"计数或当对象图传递 —— 行数是连接行数（P7）。
- ❌ 在部分投影 JOIN 实例上访问未选列并把 `None` 当真实数据/NULL，或用 `partial_user.id` 做后续查询（P3）。
- ❌ 以为 `LEFT OUTER JOIN` 会填充 `user.tweets` 空列表；它只设置单数 `user.tweet = None`，标准集合仍发 SQL（P5）。
- ❌ 对 `with_related` 后的同一批实例期待看到加载后的数据库变更；缓存列表/`__rel__` 是快照（P10）。
- ❌ 在扇出父查询 + Load 的结果上断言子对象反向指针等于每个父副本（P13）。
- ❌ 只统计 SQL 条数做选型：必须同时观测物化行数/父基数比（扇出）、水化实例数、属性访问阶段的查询、以及 `is`/`==` 身份。

### 5.3 建议的观测方法

用 Peewee 的 query hook 在两个阶段分别计数（探针即此法）：

```python
events = []
db.query_hooks.append(lambda e: events.append((e.sql, e.params, e.exc)))
# 阶段 1：物化查询
rows = list(query)
n_materialize = len(events); events.clear()
# 阶段 2：业务属性遍历
...
n_access = len(events)
```

再配合三个结构性指标：`len(rows)` 与父表基数之比（扇出因子）、`sum(len(q.row_cache) ...)`/构造器分配、以及抽样 `a is b` 与 `a == b`。仓库的 `ModelTestCase.assertQueryCount` / `assertHistory`（`tests/with_related_tests.py` 大量使用）适合把这些语义固化为回归测试——本仓库测试已经锁定了"扇出重复保留""空用户空列表""过滤父行不附加但懒回退""嵌套 3 查询"等关键契约。

---

## 6. 实测证据与复现

- 脚本：`_identity_scratch/probe.py`（仓库内，可直接 `.venv/bin/python _identity_scratch/probe.py` 运行；脚本强制 `sys.path` 指向本 checkout 的 `peewee.py`）。55 项断言覆盖 P1–P18，全部通过。
- 仓库测试（已在本环境运行）：
  - `python -m unittest tests.with_related_tests tests.prefetch_tests` → `Ran 88 tests ... OK (skipped=2)`；
  - `python -m unittest tests.results` → `Ran 48 tests ... OK`。
- 与本报告直接对应的仓库测试：
  - `tests/with_related_tests.py:87-99`（`test_backref`：三种策略均 2 查询，carol 得 `[]`）；
  - `tests/with_related_tests.py:126-147`（`test_join_strategy_parent_fanout`：JOIN 扇出的重复父行保留）；
  - `tests/with_related_tests.py:250-263`（过滤的前向 Load 不附加、懒回退）；
  - `tests/with_related_tests.py:265-278`（重复父行是不同实例、各有 backref 列表）；
  - `tests/with_related_tests.py:201-236`（MATERIALIZE 字面量 IN 参数）；
  - `tests/prefetch_tests.py:697-721`（多 FK + 子查询自带 JOIN 的预取）。
- 官方文档相关章节：`docs/peewee/relationships.rst:130-265`（懒加载与 N+1）、`:267-459`（JOIN 上下文、多表、列投影与 `attr`/`.objects()`）、`:975-1209`（with_related/Load、策略、JSON 聚合）、`:1211-1270`（prefetch 与选型指引）。

---

## 7. 关键实现位置索引（`peewee.py`）

| 机制 | 位置 |
|---|---|
| 游标行缓存与迭代（`row_cache`、`ResultIterator`） | `5355-5500`（`iterate` `5390-5403`） |
| 字段/FK/回引/ObjectId 描述符 | `FieldAccessor 5504-5520`；`ForeignKeyAccessor 5523-5557`；`BackrefAccessor 5560-5572`；`ObjectIdAccessor 5575-5591` |
| FK 列名/默认回引名/回引描述符安装 | `ForeignKeyField.bind 6666-6700` |
| `Metadata.name = 模型名小写` | `7275-7308`（`7301`） |
| `Model.__init__`（`__data__`/`__rel__`）与 pk 相等性/哈希 | `7729-7739`；`8093-8100` |
| ModelSelect 初始化、`select()`、JOIN 与属性名推断 | `8459-8482`；`8645-8675`；`_normalize_join 8506-8578`（默认 attr `8555-8559`）；`_generate_on_clause 8580-8643` |
| 游标包装器选择（单表 vs JOIN） | `_ModelQueryHelper._get_cursor_wrapper 8309-8324`；`ModelSelect._get_model_cursor_wrapper 8677-8682` |
| `with_related` 执行钩子与 `iterator()` 限制 | `BaseModelSelect._execute 8378-8384`；`iterator 8386-8390`；`with_related 8395-8399`；`__iter__ 8365-8368` |
| 列解析与 Field→列名映射 | `_resolve_model_columns 8909-8996`（`8957-8962`） |
| 单表模型行构造 | `ModelObjectCursorWrapper.process_row 9060-9068` |
| **JOIN 行还原主逻辑**（逐行新建、列水化、边接线、外连接 None、`__rel__=None` 标记、分支裁剪） | `ModelCursorWrapper.initialize 9077-9184`（裁剪 `9176-9184`）；`process_row 9186-9251`（标记注释 `9241-9243`） |
| 旧版 prefetch 装配 | `PrefetchQuery 9254-9300`；`_relate 9332-9338`；`prefetch_add_subquery 9341-9386`；`prefetch 9389-9421` |
| 桶装配 `_bucket` | `9424-9447` |
| 新版 Load/策略/窗口 Top-N/树遍历 | `Load 9450-9583`（`_resolve 9469-9478`、键策略 `9499-9519`、`_run 9521-9535`、`_windowed 9551-9583`）；`_load_related 9586-9595` |
| 查询 wrapper memoize 与 clone 重置 | `BaseQuery._execute 2209-2213`；`clone 2152-2155` |
