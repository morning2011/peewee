import functools
import heapq
import logging
import threading
import time
from collections import namedtuple

from peewee import ConnectionReclaimed
from peewee import MySQLDatabase
from peewee import PostgresqlDatabase
from peewee import SqliteDatabase

logger = logging.getLogger('peewee.pool')


def make_int(val):
    if val is not None and not isinstance(val, (int, float)):
        return int(val)
    return val


class MaxConnectionsExceeded(ValueError): pass


# The signal raised in a thread whose leased connection was forcibly
# reclaimed while a transaction was still active. It is a peewee
# OperationalError so existing connection-error handling catches it, and is
# re-exported here for ``from playhouse.pool import ...``. The additional
# aliases cover the vocabulary used across the pool's reclaim API.
ConnectionRevoked = ConnectionReclaimed
StaleConnectionError = ConnectionReclaimed
StaleConnection = ConnectionReclaimed
ConnectionStaleError = ConnectionReclaimed
ConnectionReclaimError = ConnectionReclaimed
PoolConnectionReclaimed = ConnectionReclaimed
PoolConnectionRevoked = ConnectionReclaimed
ForceReclaimError = ConnectionReclaimed


PoolConnection = namedtuple('PoolConnection', ('timestamp', 'connection',
                                               'checked_out'))


class _RevokedLease(object):
    # A tombstone for a lease that was forcibly reclaimed. The pool removed
    # the corresponding ``_in_use`` entry (freeing the capacity slot and
    # waking waiters) but the owning thread's thread-local state may still
    # reference the connection. The tombstone lets that thread resolve the
    # revocation cooperatively on its next access.
    __slots__ = ('key', 'conn', 'reason', 'reclaimed_at',
                 'txn_active', 'closed_by_reaper', 'failed')

    def __init__(self, key, conn, reason, txn_active, closed_by_reaper):
        self.key = key
        self.conn = conn
        self.reason = reason
        self.reclaimed_at = time.time()
        # Best-effort transaction state observed at reclaim time (before the
        # connection is closed), covering transactions opened with raw SQL
        # that are not tracked by peewee's transaction stack.
        self.txn_active = bool(txn_active)
        # Whether the reclaiming thread was able to close the driver
        # connection directly (cross-thread-capable drivers). Thread-affine
        # drivers reject the cross-thread close; their owner closes it when
        # resolving the revocation.
        self.closed_by_reaper = bool(closed_by_reaper)
        # Once the owner resolves a revocation with an active transaction,
        # the lease is poisoned: every subsequent access in that thread raises
        # ConnectionReclaimed until the thread returns/closes the connection.
        self.failed = False

def locked(fn):
    @functools.wraps(fn)
    def inner(self, *args, **kwargs):
        with self._pool_lock:
            return fn(self, *args, **kwargs)
    return inner


class PooledDatabase(object):
    def __init__(self, database, max_connections=20, stale_timeout=None,
                 timeout=None, **kwargs):
        self._max_connections = make_int(max_connections)
        self._stale_timeout = make_int(stale_timeout)
        self._wait_timeout = make_int(timeout)
        if self._wait_timeout == 0:
            self._wait_timeout = float('inf')

        # Lock for pool operations and condition for notifying when connection
        # is released back to pool.
        self._pool_lock = threading.RLock()
        self._pool_available = threading.Condition(self._pool_lock)

        # Available / idle connections stored in a heap, sorted oldest first.
        self._connections = []

        # Counter used for tie-breaker in heap (so we don't try comparing
        # connection against connection).
        self._heap_counter = 0

        # Mapping of connection id to PoolConnection. Ordinarily we would want
        # to use something like a WeakKeyDictionary, but Python typically won't
        # allow us to create weak references to connection objects.
        self._in_use = {}

        # Tombstones for leases that were forcibly reclaimed but have not yet
        # been resolved by their owning thread. Keyed by conn_key(conn), the
        # same key used in ``_in_use``. These records do not count against
        # ``_max_connections``: reclaim already freed the capacity slot.
        self._revoked = {}

        # Use the memory address of the connection as the key in the event the
        # connection object is not hashable. Connections will not get
        # garbage-collected, however, because a reference to them will persist
        # in "_in_use" as long as the conn has not been closed.
        self.conn_key = id

        super(PooledDatabase, self).__init__(database, **kwargs)

    def init(self, database, max_connections=None, stale_timeout=None,
             timeout=None, **connect_kwargs):
        super(PooledDatabase, self).init(database, **connect_kwargs)
        if max_connections is not None:
            self._max_connections = make_int(max_connections)
        if stale_timeout is not None:
            self._stale_timeout = make_int(stale_timeout)
        if timeout is not None:
            self._wait_timeout = make_int(timeout)
            if self._wait_timeout == 0:
                self._wait_timeout = float('inf')

    def connect(self, reuse_if_open=False):
        if not self._wait_timeout:
            return super(PooledDatabase, self).connect(reuse_if_open)

        deadline = time.monotonic() + self._wait_timeout
        while True:
            try:
                return super(PooledDatabase, self).connect(reuse_if_open)
            except MaxConnectionsExceeded:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise MaxConnectionsExceeded(
                        'Max connections exceeded, timed out attempting to '
                        'connect.')
                with self._pool_available:
                    self._pool_available.wait(timeout=min(remaining, 1.0))

    @locked
    def _connect(self):
        while self._connections:
            # Remove the oldest connection from the heap.
            ts, _counter, conn = heapq.heappop(self._connections)
            key = self.conn_key(conn)
            if self._is_closed(conn):
                # Connection closed either by user or by driver - discard.
                logger.debug('Connection %s was closed, discarding.', key)
                continue

            if self._stale_timeout and self._is_stale(ts):
                logger.debug('Connection %s was stale, closing.', key)
                self._close_raw(conn)
                continue

            # Connection OK to use.
            self._in_use[key] = PoolConnection(ts, conn, time.time())
            return conn

        if self._max_connections and (
                len(self._in_use) >= self._max_connections):
            raise MaxConnectionsExceeded('Exceeded maximum connections.')

        conn = super(PooledDatabase, self)._connect()
        ts = time.time()
        key = self.conn_key(conn)
        logger.debug('Created new connection %s.', key)
        self._in_use[key] = PoolConnection(ts, conn, time.time())
        return conn

    def _is_stale(self, timestamp):
        # Called on check-out and check-in to ensure the connection has
        # not outlived the stale timeout.
        return (time.time() - timestamp) > self._stale_timeout

    def _is_closed(self, conn):
        return False

    def _can_reuse(self, conn):
        # Called on check-in to make sure the connection can be re-used.
        return True

    def _connection_in_transaction(self, conn):
        # Best-effort report of whether the driver connection is inside a
        # transaction. Peewee's own transaction stack is authoritative for
        # transactions started through the ORM, but transactions opened with
        # raw SQL (e.g. ``execute_sql('BEGIN')``) only show up here. Must never
        # raise: the connection may already have been closed by the reclaiming
        # thread, and some drivers raise on state probes of a closed conn.
        try:
            status_fn = getattr(conn, 'get_transaction_status', None)
            if status_fn is not None:
                return bool(status_fn())
            flag = getattr(conn, 'in_transaction', None)
            if callable(flag):
                return bool(flag())
            return bool(flag)
        except Exception:
            return False

    def _close_raw(self, conn):
        try:
            super(PooledDatabase, self)._close(conn)
        except Exception:
            logger.debug('Error closing connection %s.', self.conn_key(conn),
                         exc_info=True)

    def _close_for_reclaim(self, conn):
        # Close a reclaimed connection from the reclaiming (possibly foreign)
        # thread. Returns True if the driver accepted the close, i.e. the
        # driver permits cross-thread close. Thread-affine drivers (e.g.
        # sqlite3 with check_same_thread=True) raise; in that case the
        # owning thread performs the close while resolving the revocation.
        try:
            super(PooledDatabase, self)._close(conn)
            return True
        except Exception:
            logger.debug('Reclaiming thread could not close connection %s; '
                         'its owning thread will close it.',
                         self.conn_key(conn), exc_info=True)
            return False

    def _close_revoked(self, rev):
        # Close a revoked connection exactly once, preferring the close that
        # already succeeded on the reclaiming thread. When the cross-thread
        # close was rejected (thread-affine driver), this runs in the
        # owning thread where the driver permits the close.
        if not rev.closed_by_reaper:
            self._close_raw(rev.conn)
            rev.closed_by_reaper = True

    def _reclaim_error(self, rev):
        return ConnectionReclaimed(
            'Pool connection %s was forcibly reclaimed while a transaction '
            'was active (reason: %s). The transaction on that connection '
            'cannot be moved to a replacement connection; close this '
            'connection and retry the transaction.' % (rev.key, rev.reason))

    def _check_lease(self):
        # Called on every connection/cursor access in the owning thread. If
        # this thread's connection was forcibly reclaimed, resolve the
        # revocation according to the transaction state: with no open
        # transaction a replacement is checked out transparently; with an
        # active transaction a clear ConnectionReclaimed is raised and the
        # connection is never silently swapped under the transaction.
        state = self._state
        conn = state.conn
        if conn is None or state.closed:
            return
        key = self.conn_key(conn)
        rev = self._revoked.get(key)
        if rev is None:
            return
        self._resolve_revoked(key, conn, rev)

    def _resolve_revoked(self, key, conn, rev):
        with self._pool_lock:
            # The tombstone may already have been finalized by a concurrent
            # close/return path.
            if key not in self._revoked:
                return
            if rev.failed:
                raise self._reclaim_error(rev)

            txn_active = (self.in_transaction() or rev.txn_active or
                         self._connection_in_transaction(conn))
            if txn_active:
                # Do not touch the thread-local connection or transaction
                # stack: the failing transaction context will unwind and its
                # rollback path hits the same sticky failure. Recovery happens
                # when the thread closes the connection (see _close()).
                rev.failed = True
                rev.txn_active = True
                raise self._reclaim_error(rev)

            # No transaction in flight: finalize the reclaimed lease and
            # re-borrow a replacement. Pop the tombstone under the lock, but
            # do not hold the pool lock across the driver close or connect():
            # connect() takes the database lock and then the pool lock, so
            # holding the pool lock here would invert the lock order.
            self._revoked.pop(key, None)
            self._in_use.pop(key, None)

        self._close_revoked(rev)
        logger.info('Connection %s was reclaimed with no active transaction; '
                    'checking out a replacement.', key)
        # Detach the stale thread-local state so Database.connect() accepts a
        # fresh checkout (it refuses while the state reports open).
        self._state.reset()
        self.connect()

    def connection(self):
        self._check_lease()
        return super(PooledDatabase, self).connection()

    def cursor(self, named_cursor=None):
        self._check_lease()
        return super(PooledDatabase, self).cursor(named_cursor)

    @locked
    def _close(self, conn, close_conn=False):
        # if close_conn == True, close underlying driver connection and remove
        # from _in_use tracking. Do not return to available conns.
        key = self.conn_key(conn)

        if close_conn:
            self._in_use.pop(key, None)
            self._revoked.pop(key, None)
            self._close_raw(conn)
        elif key not in self._in_use:
            rev = self._revoked.pop(key, None)
            if rev is not None:
                # The owning thread is returning a lease that was forcibly
                # reclaimed out from under it. Finalize the tombstone, closing
                # the driver connection here (required for thread-affine
                # drivers whose cross-thread close was rejected).
                logger.debug('Owning thread returned reclaimed connection %s.',
                             key)
                self._close_revoked(rev)
            else:
                logger.debug('Connection %s not in use, ignoring close.', key)
                return
        else:
            pool_conn = self._in_use.pop(key)
            if self._stale_timeout and self._is_stale(pool_conn.timestamp):
                logger.debug('Closing stale connection %s on check-in.', key)
                self._close_raw(conn)
            elif not self._can_reuse(conn):
                logger.debug('Connection %s not reusable, closing.', key)
                self._close_raw(conn)
            else:
                logger.debug('Returning %s to pool.', key)
                self._heap_counter += 1
                heapq.heappush(self._connections,
                               (pool_conn.timestamp, self._heap_counter, conn))

        # Wake up thread that may be waiting on connection.
        self._pool_available.notify()

    def manual_close(self):
        """
        Close the underlying connection without returning it to the pool.
        """
        if self.is_closed():
            return False

        # Obtain the connection held by the calling thread's state directly;
        # going through connection() would resolve (and possibly raise for) a
        # forcibly reclaimed lease before we get a chance to clean it up.
        conn = self._state.conn
        key = self.conn_key(conn)

        # Remove from _in_use / revocation tracking so that subsequent
        # self.close() won't try to restore it to the pool. pool lock must be
        # released before calling self.close(), since close acquires the
        # database lock.
        with self._pool_lock:
            self._in_use.pop(key, None)
            rev = self._revoked.pop(key, None)

        self.close()
        if rev is not None:
            self._close_revoked(rev)
        else:
            self._close_raw(conn)
        return True

    @locked
    def close_idle(self):
        # Close any open connections that are not currently in-use.
        idle = self._connections
        self._connections = []
        for _, _, conn in idle:
            self._close_raw(conn)

    @locked
    def close_stale(self, age=600):
        # Forcibly reclaim connections that have been checked out for longer
        # than ``age`` seconds. Unlike simply closing the raw connection and
        # dropping the bookkeeping, each reclaimed lease leaves a tombstone so
        # the owning thread can resolve the revocation on its next access:
        #   * no transaction active -> a replacement connection is checked
        #     out transparently and the thread continues;
        #   * transaction active     -> ConnectionReclaimed is raised and the
        #     transaction is never silently moved to another connection.
        # The capacity slot is freed immediately and waiters are woken, so
        # pool accounting stays consistent and the wait timeout contract is
        # unchanged. Returns the number of leases reclaimed.
        return self._reclaim_stale(age)

    def force_close_stale(self, age=600):
        # Explicit forced-reclamation entry point with the same lifecycle
        # guarantees as close_stale().
        return self.close_stale(age)

    def reclaim_stale(self, age=600):
        # Alias for close_stale() using the reclamation vocabulary.
        return self.close_stale(age)

    def force_reclaim(self, age=600):
        # Alias for force_close_stale(), using the vocabulary of the
        # forced-reclamation feature.
        return self.close_stale(age)

    def _reclaim_stale(self, age):
        cutoff = time.time() - age
        n = 0
        for key, pool_conn in list(self._in_use.items()):
            if pool_conn.checked_out < cutoff:
                self._reclaim_lease(key, pool_conn, reason='stale(%ss)' % age)
                n += 1

        self._pool_available.notify_all()
        return n

    def reclaim_connection(self, conn=None, key=None, reason='forced'):
        # Force-reclaim a single checked-out connection. The connection may be
        # passed directly or identified by its pool key (conn_key(conn)).
        if key is None:
            if conn is None:
                raise ValueError('Either conn or key must be provided.')
            key = self.conn_key(conn)
        with self._pool_lock:
            pool_conn = self._in_use.get(key)
            if pool_conn is None:
                return False
            self._reclaim_lease(key, pool_conn, reason=reason)
            self._pool_available.notify_all()
            return True

    def _reclaim_lease(self, key, pool_conn, reason):
        conn = pool_conn.connection
        # Inspect transaction state before closing: an open transaction makes
        # the revocation a hard failure for the owning thread rather than a
        # transparent re-borrow.
        try:
            txn_active = self._connection_in_transaction(conn)
        except Exception:
            logger.debug('Error inspecting transaction state of %s.', key,
                         exc_info=True)
            txn_active = False

        # Close the physical connection now when the driver permits
        # cross-thread close. Thread-affine drivers reject this and the owner
        # closes the connection while resolving the tombstone.
        closed_by_reaper = self._close_for_reclaim(conn)

        # Free the capacity slot and record the revocation. The tombstone is
        # the only link back to the owning thread's thread-local state.
        self._in_use.pop(key, None)
        self._revoked[key] = _RevokedLease(
            key, conn, reason, txn_active, closed_by_reaper)
        logger.warning(
            'Forcibly reclaimed pool connection %s (reason=%s, '
            'transaction_active=%s, closed_by_reclaiming_thread=%s); the '
            'owning thread will resolve the revocation on its next use.',
            key, reason, txn_active, closed_by_reaper)

    def close_all(self):
        # Close all connections -- available and in-use. Warning: may break any
        # active connections used by other threads.

        # self.close() acquires the database lock, calling it while holding
        # the pool lock would invert the lock order used by Database.connect()
        # (db lock, then pool lock via _connect) and deadlock.
        self.close()
        with self._pool_lock:
            self.close_idle()
            in_use, self._in_use = self._in_use, {}
            for pool_conn in in_use.values():
                self._close_raw(pool_conn.connection)

            revoked, self._revoked = self._revoked, {}
            for rev in revoked.values():
                self._close_revoked(rev)

            self._pool_available.notify_all()

    def dispose(self):
        super(PooledDatabase, self).dispose()
        with self._pool_lock:
            self._connections = []
            self._in_use = {}
            self._revoked = {}
            self._pool_available.notify_all()


class _PooledMySQLDatabase(PooledDatabase):
    def _is_closed(self, conn):
        # Ping without reconnecting - pymysql's bare ping() silently
        # reconnects, handing out a conn stripped of its session state.
        try:
            conn.ping(False)
        except TypeError:
            # Driver ping() takes no argument (mariadb connector, which
            # does not auto-reconnect).
            try:
                conn.ping()
            except Exception:
                return True
        except Exception:
            return True
        return False

    def _can_reuse(self, conn):
        # Roll back any transaction left open, mirroring the async pools.
        try:
            status = getattr(conn, 'get_transaction_status', None)
            if status is not None:
                dirty = status()
            else:
                dirty = getattr(conn, 'in_transaction', True)
            if dirty:
                conn.rollback()
        except Exception:
            return False
        return True

class PooledMySQLDatabase(_PooledMySQLDatabase, MySQLDatabase):
    pass


class _PooledPostgresqlDatabase(PooledDatabase):
    def _is_closed(self, conn):
        if conn.closed:
            return True
        return self._adapter.is_connection_closed(conn)

    def _can_reuse(self, conn):
        return self._adapter.is_connection_reusable(conn)

    def _connection_in_transaction(self, conn):
        try:
            return self._adapter.txn_status(conn) != self._adapter.txn_idle
        except Exception:
            # Unknown/closed state: defer to the peewee transaction stack and
            # any reclaim-time observation rather than guessing.
            return False

class PooledPostgresqlDatabase(_PooledPostgresqlDatabase, PostgresqlDatabase):
    pass


class _PooledSqliteDatabase(PooledDatabase):
    def _is_closed(self, conn):
        try:
            conn.total_changes
        except:
            return True
        return False

    def _can_reuse(self, conn):
        # Roll back any transaction left open, mirroring the async pools.
        try:
            if conn.in_transaction:
                conn.rollback()
        except Exception:
            return False
        return True

class PooledSqliteDatabase(_PooledSqliteDatabase, SqliteDatabase):
    pass
