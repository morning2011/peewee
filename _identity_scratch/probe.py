#!/usr/bin/env python3
"""Probe Peewee 4.x join-hydration vs prefetch/with_related identity semantics.

Run with the repo venv python from anywhere; forces repo-local peewee import.
"""
import sys
import os
from collections import Counter

REPO = "/srv/fb2/morning2011/0038-peewee-10-7ffa1311"
sys.path.insert(0, REPO)

import peewee  # noqa: E402
print("peewee", peewee.__version__, peewee.__file__)
from peewee import (  # noqa: E402
    SqliteDatabase, Model, CharField, TextField, IntegerField,
    ForeignKeyField, Load, prefetch, PREFETCH_TYPE, JOIN,
)

db = SqliteDatabase(":memory:")
query_log = []


def _hook(event):
    query_log.append((event.sql, event.params, getattr(event, "exc", None)))


db.query_hooks.append(_hook)


class Base(Model):
    class Meta:
        database = db


class User(Base):
    username = CharField(unique=True)


class Profile(Base):
    user = ForeignKeyField(User, backref="profile", unique=True, null=True)
    bio = TextField(null=True)


class Tweet(Base):
    user = ForeignKeyField(User, backref="tweets", null=True)
    content = TextField()
    ts = IntegerField(default=0)


class Note(Base):
    user = ForeignKeyField(User, backref="notes")
    body = TextField()


class Favorite(Base):
    tweet = ForeignKeyField(Tweet, backref="favorites")
    name = CharField()


db.create_tables([User, Profile, Tweet, Note, Favorite])

alice = User.create(username="alice")
bob = User.create(username="bob")
carol = User.create(username="carol")
Profile.create(user=alice, bio="alice profile")
a1 = Tweet.create(user=alice, content="alice-1", ts=1)
a2 = Tweet.create(user=alice, content="alice-2", ts=2)
a3 = Tweet.create(user=alice, content="alice-3", ts=3)
b1 = Tweet.create(user=bob, content="bob-1", ts=1)
n1 = Note.create(user=alice, body="alice-note")
n2 = Note.create(user=bob, body="bob-note-1")
n3 = Note.create(user=bob, body="bob-note-2")
Favorite.create(tweet=a1, name="like")
Favorite.create(tweet=a1, name="love")
Favorite.create(tweet=b1, name="like")
Tweet.create(user=999, content="orphan-user-999")          # no parent row
Tweet.create(user=None, content="null-user")              # nullable FK
query_log.clear()

PASS = []


def section(title):
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def reset():
    query_log.clear()


def qcount():
    return len(query_log)


def print_sql(limit=6):
    for sql, params, exc in query_log[:limit]:
        print("    SQL>", " ".join(sql.split()))
        if params:
            print("      params:", params)


def check(name, cond, detail=""):
    PASS.append((name, bool(cond)))
    print(f"  [{'OK ' if cond else 'FAIL'}] {name} {detail}")


# ---------------------------------------------------------------- P1
section("P1 独立查询之间没有身份映射: User.get 两次")
u1 = User.get(User.username == "alice")
u2 = User.get(User.username == "alice")
print("  u1 is u2:", u1 is u2, "| u1 == u2:", u1 == u2,
      "| hash equal:", hash(u1) == hash(u2), "| pk:", u1._pk)
check("separate loads are distinct objects", u1 is not u2)
check("Model.__eq__ is pk-based", u1 == u2)

# ---------------------------------------------------------------- P2
section("P2 多对一 JOIN 全投影: Tweet.select(Tweet, User).join(User)")
reset()
q = Tweet.select(Tweet, User).join(User).order_by(Tweet.id)
rows = list(q)
print("  queries during materialization:", qcount())
print_sql()
print("  rows:", [(t.content, t.user.username) for t in rows])
t_a1 = next(t for t in rows if t.content == "alice-1")
t_a2 = next(t for t in rows if t.content == "alice-2")
check("t.user is the joined __rel__ instance",
      t_a1.__rel__.get("user") is t_a1.user)
check("same author across two tweet rows -> DIFFERENT User objects",
      t_a1.user is not t_a2.user,
      f"(eq={t_a1.user == t_a2.user})")
reset()
_ = [t.user.username for t in rows]
check("accessing wired t.user after join issues 0 queries", qcount() == 0,
      f"(queries={qcount()})")
check("re-iterating same query reuses cached row instances",
      list(q)[0] is rows[0])

# ---------------------------------------------------------------- P3
section("P3 部分投影(文档示例): Tweet.select(Tweet.content, User.username)")
reset()
q = Tweet.select(Tweet.content, User.username).join(User).order_by(Tweet.id)
rows = list(q)
print("  queries:", qcount())
print_sql()
t0 = rows[0]
print("  root __data__ keys:", sorted(t0.__data__.keys()))
ju = t0.user
print("  t0.user =", type(ju).__name__, "username=", ju.username,
      "| joined user _pk =", ju._pk)
print("  tweet __rel__ keys:", list(t0.__rel__.keys()))
check("partial join still wires t.user via __rel__",
      t0.__rel__.get("user") is ju and ju.username == "alice")
check("unprojected root PK reads as None", t0._pk is None)
check("unprojected related PK reads as None", ju._pk is None)
check("partial instance does NOT equal a fully-loaded User(1)",
      ju != User(id=1))
reset()
_ = [(t.content, t.user.username) for t in rows]
check("traversal over partial projection issues 0 queries", qcount() == 0,
      f"(queries={qcount()})")
try:
    User.get(User.id == t0.user.id)
    check("lazy lookup by missing projected pk", False, "unexpected hit")
except User.DoesNotExist:
    check("User.get(User.id == None) -> DoesNotExist", True)

# ---------------------------------------------------------------- P4
section("P4 一对多方向 JOIN 全投影: User.select(User, Tweet).join(Tweet)")
reset()
q = User.select(User, Tweet).join(Tweet).order_by(User.id, Tweet.id)
rows = list(q)
print("  SQL row count:", len(rows), "| queries:", qcount())
print_sql()
for u in rows:
    joined = u.__dict__.get("tweet", "<no 'tweet' attr>")
    print(f"  user={u.username:6s} pk={u._pk} id(obj)={id(u):>12} "
          f"| u.tweet={getattr(joined, 'content', joined)!r:12} "
          f"| __rel__={list(u.__rel__)} | instance-dict keys={list(u.__dict__)}")
alice_rows = [u for u in rows if u.username == "alice"]
check("one root object PER JOIN ROW (alice has 3 tweets -> 3 User)",
      len(alice_rows) == 3)
check("duplicate roots are distinct Python identities",
      len({id(u) for u in alice_rows}) == 3)
check("duplicate roots compare equal by pk",
      all(u == alice_rows[0] for u in alice_rows))
u0 = alice_rows[0]
canon = list(u0.tweets)
joined_child = u0.tweet
print("  u0.tweets descriptor query SQL:", str(u0.tweets.sql()).splitlines()[0][:110])
check("joined child is NOT the same object as any lazy backref row",
      all(t is not joined_child for t in canon))
check("joined child equals (pk) one of the backref rows",
      any(t == joined_child for t in canon))
reset()
for u in alice_rows:
    list(u.tweets)
check("iterating canonical u.tweets on each duplicated root -> 3 queries",
      qcount() == 3, f"(queries={qcount()})")
reset()
list(alice_rows[0].tweets)
list(alice_rows[0].tweets)
check("each access to u.tweets returns a FRESH query (2 accesses = 2 SQL)",
      qcount() == 2, f"(queries={qcount()})")

# ---------------------------------------------------------------- P5
section("P5 LEFT OUTER JOIN 空关联(用户无推文): User...left_outer_join(Tweet)")
reset()
q = User.select(User, Tweet).left_outer_join(Tweet).order_by(User.id, Tweet.id)
rows = list(q)
print("  SQL row count:", len(rows), "| queries:", qcount())
print_sql()
for u in rows:
    marker = u.__dict__.get("tweet", "<attr missing>")
    print(f"  user={u.username:6s} u.tweet={marker if marker is None else marker.content!r}")
carol = next(u for u in rows if u.username == "carol")
check("empty outer branch sets singular join attr to None",
      "tweet" in carol.__dict__ and carol.tweet is None)
reset()
got = [t.content for t in carol.tweets]
check("canonical backref on empty user still runs a lazy query",
      got == [] and qcount() == 1, f"(got={got}, queries={qcount()})")

# ---------------------------------------------------------------- P6
section("P6 前向外键 LEFT JOIN 且父行缺失: Tweet...left_outer_join(User)")
reset()
q = (Tweet.select(Tweet, User).left_outer_join(User)
     .where(Tweet.content.in_(["orphan-user-999", "null-user"]))
     .order_by(Tweet.id))
rows = list(q)
print("  queries:", qcount())
print_sql()
for t in rows:
    print(f"  tweet={t.content:16s} __data__[user]={t.__data__.get('user')!r} "
          f"__rel__[user]={t.__rel__.get('user', '<ABSENT>')!r}")
reset()
results = []
for t in rows:
    try:
        results.append((t.content, "value=" + repr(t.user)))
    except Exception as e:
        results.append((t.content, type(e).__name__))
print("  accessing t.user ->", results)
check("missing-parent outer join writes None marker in __rel__",
      all(t.__rel__.get("user", "ABSENT") is None for t in rows))
check("marker suppresses lazy query (0 queries on access)", qcount() == 0,
      f"(queries={qcount()})")

section("P6b 同样的孤儿/空 FK 但走单表查询(无 JOIN 标记)")
reset()
orphan = Tweet.get(Tweet.content == "orphan-user-999")
try:
    print("  orphan.user ->", orphan.user)
except User.DoesNotExist:
    print("  orphan.user raised User.DoesNotExist; queries =", qcount())
nullt = Tweet.get(Tweet.content == "null-user")
print("  null-user tweet.user ->", repr(nullt.user), "(nullable FK, no query)")
check("orphan FK without join triggers lazy get", qcount() >= 1)

# ---------------------------------------------------------------- P7
section("P7 只投影父列 + 一对多 JOIN: 行重复但关联边被裁剪")
reset()
q = User.select(User.id, User.username).join(Tweet).order_by(User.id)
rows = list(q)
print("  returned rows:", len(rows), "| distinct pk:",
      len({u.id for u in rows}), "| queries:", qcount())
print_sql()
for u in rows:
    print(f"  pk={u.id} {u.username} | 'tweet' in instance __dict__: "
          f"{'tweet' in u.__dict__} | __rel__={list(u.__rel__)}")
check("parent-only projection still fans out rows (4 rows for 3 users)",
      len(rows) == 4)
check("no joined-child attribute is attached (edge pruned)",
      all("tweet" not in u.__dict__ for u in rows))
reset()
for u in rows:
    list(u.tweets)
check("caller following canonical collection pays one query PER DUPLICATE ROW",
      qcount() == len(rows), f"(queries={qcount()}, rows={len(rows)})")

# ---------------------------------------------------------------- P8
section("P8 两个一对多分支的 JOIN -> 笛卡尔积")
reset()
q = (User.select(User, Tweet, Note)
     .join(Tweet)
     .switch(User)
     .join(Note)
     .order_by(User.id, Tweet.id, Note.id))
rows = list(q)
print("  cartesian rows:", len(rows), "| per user:", Counter(u.username for u in rows))
print_sql()
r0 = rows[0]
print("  first row root:", r0.username, "| r0.tweet =", r0.tweet.content,
      "| r0.note =", r0.note.body)
check("alice: 3 tweets x 1 note = 3 rows; bob: 1 x 2 = 2",
      Counter(u.username for u in rows) == Counter({"alice": 3, "bob": 2}))
check("every SQL row yields a fresh root instance",
      len({id(u) for u in rows}) == len(rows))

# ---------------------------------------------------------------- P9
section("P9 旧版 prefetch(): User.select().prefetch(Tweet.select())")
reset()
q = User.select().order_by(User.id)
users = prefetch(q, Tweet.select().order_by(Tweet.id))
print("  returned users:", len(users), "| queries:", qcount())
print_sql()
for u in users:
    print(f"  {u.username}: tweets={[t.content for t in u.tweets]} "
          f"| 'tweets' cached in __dict__: {'tweets' in u.__dict__}")
alice = users[0]
check("backref attribute is a cached list (not a query) after prefetch",
      isinstance(alice.__dict__.get("tweets"), list))
check("bidirectional closure: tweet.user IS the parent instance",
      all(t.user is alice for t in alice.tweets))
check("many-to-one side shares ONE User instance across all children",
      len({id(t.__rel__["user"]) for t in alice.tweets}) == 1)
check("prefetch returned list reuses query's cached root instances",
      q[0] is users[0])
reset()
_ = [(u.username, [t.content for t in u.tweets]) for u in users]
check("accessing prefetched graph issues 0 extra queries", qcount() == 0)

# ---------------------------------------------------------------- P10
section("P10 新版 with_related(Load(User.tweets))")
reset()
q = User.select().order_by(User.id).with_related(Load(User.tweets))
users = list(q)
print("  queries:", qcount())
print_sql()
for u in users:
    print(f"  {u.username}: {[t.content for t in u.tweets]} "
          f"| closure_ok={all(t.user is u for t in u.tweets)}")
carol = next(u for u in users if u.username == "carol")
check("empty association is a cached empty list (not missing)",
      carol.tweets == [] and "tweets" in carol.__dict__)
check("re-iteration yields same root identities", list(q)[0] is users[0])
reset()
_ = [(u.username, [t.content for t in u.tweets]) for u in users]
check("all attribute access after load -> 0 queries", qcount() == 0)
new_tweet = Tweet.create(user=carol, content="carol-new-after-load")
print("  [visibility] inserted carol tweet AFTER load; cached list length =",
      len(carol.tweets))
fresh_carol = User.get(User.username == "carol")
check("cached list is a point-in-time snapshot (does not see later insert)",
      len(carol.tweets) == 0)
check("a fresh backref query sees the committed new row",
      [t.content for t in fresh_carol.tweets] == ["carol-new-after-load"])
query_log.clear()

# ---------------------------------------------------------------- P11
section("P11 with_related 前向外键 Load(Tweet.user): 实例复用")
reset()
q = Tweet.select().order_by(Tweet.id).with_related(Load(Tweet.user))
ts = list(q)
print("  queries:", qcount())
print_sql()
for t in ts:
    u = t.__rel__.get("user")
    print(f"  {t.content:16s} -> {u.username if u else '<not attached>'}")
alice_ts = [t for t in ts if t.content.startswith("alice")]
check("same author is ONE shared User instance across tweet rows",
      alice_ts[0].user is alice_ts[1].user and alice_ts[0].user is alice_ts[2].user)
reset()
_ = [t.user.username for t in alice_ts]
check("accessing loaded forward FK -> 0 queries", qcount() == 0)
orphan_t = next(t for t in ts if t.content == "orphan-user-999")
reset()
try:
    orphan_t.user
    print("  orphan t.user unexpectedly attached")
except User.DoesNotExist:
    print("  excluded/orphan FK access falls back to lazy User.get -> DoesNotExist; "
          "queries:", qcount())
check("unattached FK keeps lazy-load fallback", qcount() == 1)

# ---------------------------------------------------------------- P12
section("P12 带过滤的 Load: 预取的是关系查询的视图, 不修改父集合")
reset()
recent = Tweet.select().where(Tweet.content != "alice-1")
q = User.select().order_by(User.id).with_related(Load(User.tweets, recent))
users = list(q)
alice = next(u for u in users if u.username == "alice")
print("  alice loaded tweets (filter excludes alice-1):",
      [t.content for t in alice.tweets])
check("filtered relation query defines visible graph",
      sorted(t.content for t in alice.tweets) == ["alice-2", "alice-3"])

section("P12b 前向 Load 的关系查询过滤掉某父行 -> 不附加但保留懒加载")
others = User.select().where(User.username != "alice")
q = Tweet.select().order_by(Tweet.id).with_related(Load(Tweet.user, others))
ts = list(q)
a1_t = next(t for t in ts if t.content == "alice-1")
print("  alice-1 tweet __rel__[user] =", a1_t.__rel__.get("user", "<ABSENT>"))
check("filtered-out forward parent is simply not attached",
      "user" not in a1_t.__rel__)
reset()
print("  lazy fallback access ->", a1_t.user.username, "; queries:", qcount())
check("lazy fallback still resolves the real row from DB",
      a1_t.user.username == "alice" and qcount() == 1)

# ---------------------------------------------------------------- P13
section("P13 JOIN 扇出的父查询 + with_related: 重复父实例的桶共享与身份偏向")
reset()
q = (User.select(User.id, User.username).join(Tweet)
     .where(Tweet.content.in_(["alice-1", "alice-2"]))
     .with_related(Load(User.tweets)))
rows = list(q)
print("  parent rows:", [(u.username, u._pk, id(u)) for u in rows],
      "| queries:", qcount())
u0, u1 = rows
print("  u0.tweets is u1.tweets (same bucket list)?", u0.tweets is u1.tweets)
for t in u0.tweets:
    print(f"    child {t.content}: t.user is u0? {t.user is u0} | "
          f"t.user is u1? {t.user is u1}")
check("duplicate parents share one bucket list object",
      u0.tweets is u1.tweets)
check("child back-pointer lands on the LAST duplicate parent (no identity map)",
      all(t.user is u1 for t in u0.tweets) and
      not any(t.user is u0 for t in u0.tweets))

# ---------------------------------------------------------------- P14
section("P14 嵌套 Load.then: User -> Tweet -> Favorite, 3 条 SQL")
reset()
q = User.select().order_by(User.id).with_related(
    Load(User.tweets).then(Load(Tweet.favorites)))
users = list(q)
print("  queries:", qcount())
print_sql()
alice = next(u for u in users if u.username == "alice")
for t in alice.tweets:
    print(f"  {t.content}: favorites={[f.name for f in t.favorites]} "
          f"| fav.tweet is t? {all(f.tweet is t for f in t.favorites)}")
check("one query per Load node (3 total)", qcount() == 3)
check("nested bucketing closes identity both directions",
      all(f.tweet is t for t in alice.tweets for f in t.favorites))

# ---------------------------------------------------------------- P15 scale
section("P15 规模对比: 100 users x 10 tweets")
db2 = SqliteDatabase(":memory:")


class U2(Base):
    class Meta:
        database = db2
        table_name = "u2"


class T2(Base):
    user = ForeignKeyField(U2, backref="ts")
    body = TextField()

    class Meta:
        database = db2
        table_name = "t2"


db2.create_tables([U2, T2])
db2.query_hooks.append(lambda e: query_log.append((e.sql, e.params, None)))
query_log.clear()
with db2.atomic():
    us = [U2.create(username=f"u{i}") for i in range(100)]
    for i, u in enumerate(us):
        for j in range(10):
            T2.create(user=u, body=f"t{i}-{j}")
query_log.clear()

import time
t0 = time.perf_counter()
jq = U2.select(U2, T2).join(T2)
jrows = list(jq)
jt = time.perf_counter() - t0
j_queries = qcount()
query_log.clear()
t0 = time.perf_counter()
pq = U2.select()
pusers = prefetch(pq, T2.select())
pt = time.perf_counter() - t0
p_queries = qcount()
print(f"  JOIN  : SQL={j_queries}  root objects={len(jrows)} "
      f"(+{len(jrows)} child objs)  time={jt*1000:.1f}ms")
print(f"  PREFET: SQL={p_queries}  root objects={len(pusers)} "
      f"child objects={sum(len(u.ts) for u in pusers)}  time={pt*1000:.1f}ms")
query_log.clear()
t0 = time.perf_counter()
for u in jrows:  # each fan-out duplicate root's canonical collection
    list(u.ts)
lazy_q = qcount()
lazy_t = time.perf_counter() - t0
print(f"  JOIN-fanned roots then canonical u.ts per root: "
      f"+{lazy_q} queries in {lazy_t*1000:.1f}ms")
query_log.clear()
t0 = time.perf_counter()
for u in pusers:
    list(u.ts)
print(f"  PREFETCH graph attribute sweep: +{qcount()} queries in "
      f"{(time.perf_counter()-t0)*1000:.1f}ms")

# ---------------------------------------------------------------- P16
section("P16 .objects() 平铺: 列直接挂到根模型实例, 不建子对象图")
reset()
q = (Tweet.select(Tweet.content, User.username)
     .join(User).objects().order_by(Tweet.id))
flat = list(q)
print("  queries:", qcount())
print_sql()
f0 = flat[0]
print("  type:", type(f0).__name__, "| content via __data__:", f0.__data__.get("content"),
      "| username in instance __dict__:", f0.__dict__.get("username"))
check("objects() flattens joined column onto root instance __dict__",
      isinstance(f0, Tweet) and f0.username == "alice" and "user" not in f0.__rel__)
reset()
_ = [f.username for f in flat]
check("flat attribute sweep issues 0 queries", qcount() == 0)

section("P17 JOIN 结果经 .dicts() 的列名冲突/去重行为(双表同名列)")
reset()
q = User.select(User.id, Tweet.id).join(Tweet).dicts()
drows = list(q)
print("  rows:", len(drows), "| first row keys:", list(drows[0].keys()))
print("  first:", drows[0])
check("dict rows keep deduped column names (id / id_2 style)",
      all(len(r) == 2 for r in drows))

# ---------------------------------------------------------------- P18
section("P18 PK 相等性如何影响应用层去重与身份键")
reset()
q = User.select(User, Tweet).join(Tweet).order_by(User.id, Tweet.id)
jrows = list(q)
alice_dups = [u for u in jrows if u.username == "alice"]
aset = set(alice_dups)
print("  3 alice duplicate instances -> set() collapses to:", len(aset),
      "| survivor is first row's root?", next(iter(aset)) is alice_dups[0])
idmap = {id(u): u for u in alice_dups}
check("set() uses pk eq/hash and collapses row-duplicates", len(aset) == 1)
check("id()-keyed map keeps all three identities", len(idmap) == 3)
# Dirty tracking is per instance: mutate one duplicate, others unaffected.
alice_dups[0].username = "ALICE-CHANGED"
print("  after mutating alice_dups[0].username:",
      [u.username for u in alice_dups],
      "| dirty of dup0:", alice_dups[0]._dirty)
check("each duplicate carries independent dirty state",
      alice_dups[1]._dirty == set() and "username" in alice_dups[0]._dirty)

section("SUMMARY")
failed = [n for n, ok in PASS if not ok]
for n, ok in PASS:
    print(f"  {'OK  ' if ok else 'FAIL'} {n}")
print(f"\n{len(PASS)-len(failed)}/{len(PASS)} checks passed")
sys.exit(1 if failed else 0)
