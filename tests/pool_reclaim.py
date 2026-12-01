"""Tests for reliable forced connection reclamation in playhouse.pool.

Covers the lifecycle contract:

* reclaim -> re-borrow -> return stays consistent with capacity accounting
  and the waiter timeout convention;
* thread-affine drivers and cross-thread-closable drivers share one external
  contract;
* a connection reclaimed while a transaction is active produces a clear
  ConnectionReclaimed failure and is never silently swapped for another
  connection.
"""
import os
import threading
import time
import unittest

from peewee import OperationalError
from playhouse.pool import ConnectionReclaimed
from playhouse.pool import PoolConnection
from playhouse.pool import PooledSqliteDatabase
from tests.pool import FakeDatabase
from tests.pool import FakePooledDatabase
from tests.pool import FakeTransaction


RECLAIM_DB = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), '..', 'pool_reclaim_test.db')


def backdate_checked_out(db, key, age=10000):
    # Move the checkout timestamp far enough into the past that close_stale()
    # selects the lease regardless of scheduler timing.
    pc = db._in_use[key]
    db._in_use[key] = PoolConnection(pc.timestamp, pc.connection,
                                    time.time() - age)


def remove_db_files(path):
    for suffix in ('', '-wal', '-shm'):
        try:
            os.unlink(path + suffix)
        except OSError:
            pass


class AffineConn(object):
    # Stand-in for a thread-affine driver (sqlite3 with
    # check_same_thread=True): only the creating thread may close/use it.
    def __init__(self):
        self.owner = threading.get_ident()
        self.closed = False
        self.in_transaction = False

    def close(self):
        if threading.get_ident() != self.owner:
            raise RuntimeError(
                'SQLite objects created in a thread can only be used in '
                'that same thread')
        self.closed = True


class AffineDriverDB(FakeDatabase):
    def _connect(self):
        self.counter += 1
        return AffineConn()

    def _close(self, conn):
        self.closed_counter += 1
        conn.close()


class AffinePool(FakePooledDatabase, AffineDriverDB):
    pass


class CrossConn(object):
    # Stand-in for a driver that permits close() from any thread
    # (psycopg2 / pymysql / sqlite check_same_thread=False).
    def __init__(self):
        self.closed = False
        self.in_transaction = False

    def close(self):
        self.closed = True


class CrossDriverDB(FakeDatabase):
    def _connect(self):
        self.counter += 1
        return CrossConn()

    def _close(self, conn):
        self.closed_counter += 1
        conn.close()


class CrossPool(FakePooledDatabase, CrossDriverDB):
    pass


class TestForcedReclamationUnit(unittest.TestCase):
    def test_reclaim_leaves_tombstone_and_frees_slot(self):
        db = FakePooledDatabase('testing', max_connections=5)
        try:
            self.assertEqual(db.connection(), 1)
            backdate_checked_out(db, 1)

            self.assertEqual(db.close_stale(age=1), 1)

            # The capacity slot is freed and a tombstone links the owner state.
            self.assertNotIn(1, db._in_use)
            self.assertIn(1, db._revoked)
            rev = db._revoked[1]
            self.assertIs(rev.conn, 1)
            self.assertFalse(rev.failed)
            # The cross-thread-capable fake accepted the reaper's close.
            self.assertTrue(rev.closed_by_reaper)
            self.assertEqual(db.closed_counter, 1)
            self.assertEqual(len(db._in_use), 0)

            # The freed slot can immediately back a new checkout.
            self.assertEqual(db._connect(), 2)
            self.assertIn(2, db._in_use)
        finally:
            db.close_all()

    def test_reclaim_without_transaction_reborrows_transparently(self):
        db = FakePooledDatabase('testing', max_connections=5)
        try:
            self.assertEqual(db.connection(), 1)
            backdate_checked_out(db, 1)
            self.assertEqual(db.force_close_stale(age=1), 1)

            # The owning thread's next access resolves the revocation and
            # checks out a replacement without any explicit reconnect.
            self.assertEqual(db.connection(), 2)
            self.assertIs(db._state.conn, 2)
            self.assertEqual(db._revoked, {})
            self.assertIn(2, db._in_use)
            # Old connection was closed exactly once (by the reaper).
            self.assertEqual(db.closed_counter, 1)

            # Returning the replacement goes through the normal lifecycle.
            db.close()
            self.assertEqual([conn for _, _, conn in db._connections], [2])
            self.assertEqual(db._in_use, {})
        finally:
            db.close_all()

    def test_reclaim_with_transaction_raises_clear_failure(self):
        db = FakePooledDatabase('testing', max_connections=5)
        try:
            self.assertEqual(db.connection(), 1)
            txn = db.transaction()
            txn.__enter__()  # Push a transaction onto this thread's stack.
            self.assertTrue(db.in_transaction())

            backdate_checked_out(db, 1)
            self.assertTrue(db.reclaim_connection(key=1))
            rev = db._revoked[1]
            self.assertFalse(rev.failed)

            # The holder must get the dedicated failure, typed as an
            # OperationalError so generic connection-error handling catches it.
            with self.assertRaises(ConnectionReclaimed) as cm:
                db.connection()
            self.assertIsInstance(cm.exception, OperationalError)
            self.assertTrue(rev.failed)

            # The in-flight transaction is never moved to a new connection.
            self.assertIs(db._state.conn, 1)
            self.assertEqual(db.counter, 1)
            self.assertNotIn(2, db._in_use)

            # The failure is sticky for the poisoned session: the rollback path
            # (cursor access) raises the same clear error.
            with self.assertRaises(ConnectionReclaimed):
                db.cursor()

            # Once the transaction unwinds and the thread closes the
            # connection, the tombstone is finalized and the thread recovers.
            db._state.transactions.pop()
            db.close()
            self.assertEqual(db._revoked, {})
            self.assertTrue(db._state.closed)

            self.assertEqual(db.connection(), 2)
            self.assertIn(2, db._in_use)
            db.close()
        finally:
            db.close_all()

    def test_reclaim_unknown_connection_is_noop(self):
        db = FakePooledDatabase('testing')
        try:
            self.assertFalse(db.reclaim_connection(key=999))
            with self.assertRaises(ValueError):
                db.reclaim_connection()
        finally:
            db.close_all()

    def test_reclaim_entry_point_aliases(self):
        for method_name in ('close_stale', 'force_close_stale',
                            'reclaim_stale', 'force_reclaim'):
            db = FakePooledDatabase('testing')
            try:
                self.assertEqual(db.connection(), 1)
                backdate_checked_out(db, 1)
                method = getattr(db, method_name)
                self.assertEqual(method(age=1), 1, method_name)
                self.assertIn(1, db._revoked, method_name)
            finally:
                db.close_all()

    def test_reclaim_wakes_waiting_thread_and_honors_timeout(self):
        db = FakePooledDatabase('testing', max_connections=1, timeout=2)
        try:
            self.assertEqual(db.connection(), 1)
            results = []
            errors = []

            def waiter():
                db._state.closed = True  # Simulate a fresh worker thread.
                try:
                    db.connect()
                    results.append(db.connection())
                except Exception as exc:
                    errors.append(exc)

            thread = threading.Thread(target=waiter)
            thread.start()
            time.sleep(0.1)  # Let the waiter block on the condition.

            backdate_checked_out(db, 1)
            self.assertEqual(db.close_stale(age=1), 1)

            thread.join(timeout=3)
            self.assertFalse(thread.is_alive(), 'Waiter was not woken.')
            self.assertEqual(errors, [])
            self.assertEqual(results, [2])  # Reclaimed slot -> new lease.
            db.close()
        finally:
            db.close_all()

    def test_capacity_statistics_match_live_leases_after_reclaim(self):
        db = FakePooledDatabase('testing', max_connections=2)
        try:
            self.assertEqual(db.connection(), 1)  # Main-thread lease.
            self.assertEqual(db._connect(), 2)    # Second live lease.
            self.assertEqual(len(db._in_use), 2)

            # Reclaim one of the two leases: accounting must drop the slot.
            backdate_checked_out(db, 1)
            self.assertEqual(db.close_stale(age=1), 1)
            self.assertEqual(len(db._in_use), 1)
            self.assertEqual(set(db._in_use), {2})

            # A new lease fits in the freed capacity instead of raising
            # MaxConnectionsExceeded.
            self.assertEqual(db._connect(), 3)
            self.assertEqual(set(db._in_use), {2, 3})
        finally:
            db.close_all()

    def test_thread_affine_driver_owner_closes_and_reborrows(self):
        db = AffinePool('testing', max_connections=5)
        ready = threading.Event()
        proceed = threading.Event()
        outcome = {}

        def worker():
            try:
                db.connect()
                conn = db.connection()
                outcome['before'] = conn
                outcome['key'] = db.conn_key(conn)
                ready.set()
                self.assertTrue(proceed.wait(timeout=5))
                new_conn = db.connection()  # Resolves revocation in owner.
                outcome['after'] = new_conn
                outcome['ok'] = True
            except Exception as exc:
                outcome['ok'] = False
                outcome['error'] = repr(exc)
            finally:
                try:
                    db.close()
                except Exception:
                    pass

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(ready.wait(timeout=2))
            key = outcome['key']
            old = outcome['before']

            backdate_checked_out(db, key)
            self.assertEqual(db.close_stale(age=1), 1)

            # The reclaiming (main) thread could not close the affine conn.
            self.assertFalse(old.closed)
            rev = db._revoked[key]
            self.assertFalse(rev.closed_by_reaper)

            proceed.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertTrue(outcome.get('ok'), outcome)

            # The owning thread closed the old conn itself and holds a new one.
            self.assertTrue(old.closed)
            self.assertIsNot(outcome['after'], old)
            self.assertEqual(db._revoked, {})
        finally:
            proceed.set()
            thread.join(timeout=5)
            db.close_all()

    def test_cross_thread_closable_driver_txn_failure(self):
        db = CrossPool('testing', max_connections=5)
        ready = threading.Event()
        proceed = threading.Event()
        outcome = {}

        def worker():
            try:
                db.connect()
                conn = db.connection()
                key = db.conn_key(conn)
                txn = db.transaction()
                txn.__enter__()  # Peewee transaction stack in the worker.
                ready.set()
                self.assertTrue(proceed.wait(timeout=5))
                try:
                    db.cursor()
                    outcome['raised'] = False
                except ConnectionReclaimed:
                    outcome['raised'] = True
                finally:
                    db._state.transactions.pop()
                    db.close()
                    outcome['cleaned'] = True
            except Exception as exc:
                outcome['error'] = repr(exc)

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(ready.wait(timeout=2))
            key = next(iter(db._in_use))
            old = db._in_use[key].connection

            backdate_checked_out(db, key)
            self.assertEqual(db.close_stale(age=1), 1)

            # Cross-thread driver was closed by the reaper immediately.
            self.assertTrue(old.closed)
            self.assertTrue(db._revoked[key].closed_by_reaper)

            proceed.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertTrue(outcome.get('raised'), outcome)
            self.assertTrue(outcome.get('cleaned'), outcome)
            self.assertEqual(db._revoked, {})
        finally:
            proceed.set()
            thread.join(timeout=5)
            db.close_all()


class TestForcedReclamationSqliteIntegration(unittest.TestCase):
    def setUp(self):
        remove_db_files(RECLAIM_DB)
        self.db = PooledSqliteDatabase(
            RECLAIM_DB, max_connections=4, timeout=5,
            check_same_thread=False)
        self.db.connect()
        self.db.execute_sql(
            'create table reclaim_t (id integer primary key, v integer)')
        self.db.close()

    def tearDown(self):
        try:
            self.db.close_all()
        finally:
            remove_db_files(RECLAIM_DB)

    def _backdate_worker_lease(self, conn):
        key = self.db.conn_key(conn)
        backdate_checked_out(self.db, key)
        return key

    def test_cross_thread_driver_continues_without_transaction(self):
        ready = threading.Event()
        proceed = threading.Event()
        outcome = {}

        def worker():
            self.db.connect()
            c1 = self.db.connection()
            outcome['c1'] = c1
            try:
                self.db.execute_sql('insert into reclaim_t (v) values (1)')
                ready.set()
                self.assertTrue(proceed.wait(timeout=5))
                self.db.execute_sql('insert into reclaim_t (v) values (2)')
                outcome['count'] = self.db.execute_sql(
                    'select count(*) from reclaim_t').fetchone()[0]
                outcome['c2'] = self.db.connection()
                outcome['ok'] = True
            except Exception as exc:
                outcome['ok'] = False
                outcome['error'] = repr(exc)
            finally:
                self.db.close()

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(ready.wait(timeout=2))
            self._backdate_worker_lease(outcome['c1'])
            self.assertEqual(self.db.close_stale(age=1), 1)
            proceed.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertTrue(outcome.get('ok'), outcome)
            self.assertEqual(outcome['count'], 2)
            self.assertIsNot(outcome['c2'], outcome['c1'])
            # Exactly one live tracked connection after the worker returns.
            self.assertEqual(
                len(self.db._connections) + len(self.db._in_use), 1)
        finally:
            proceed.set()
            thread.join(timeout=5)

    def test_thread_affine_driver_continues_in_owner_thread(self):
        # Default sqlite threading semantics (check_same_thread=True): the
        # pool's reclaiming thread cannot close the worker's connection, but
        # the owner resolves the revocation and re-borrows itself.
        remove_db_files(RECLAIM_DB)
        self.db = PooledSqliteDatabase(RECLAIM_DB, max_connections=4,
                                        timeout=5)  # Affine by default.
        self.db.connect()
        self.db.execute_sql(
            'create table reclaim_t (id integer primary key, v integer)')
        self.db.close()
        # Close the main-thread idle connection so the worker's checkout
        # creates a connection owned by the worker thread.
        self.db.close_idle()

        ready = threading.Event()
        proceed = threading.Event()
        outcome = {}

        def worker():
            self.db.connect()
            c1 = self.db.connection()
            outcome['c1'] = c1
            try:
                self.db.execute_sql('insert into reclaim_t (v) values (1)')
                ready.set()
                self.assertTrue(proceed.wait(timeout=5))
                self.db.execute_sql('insert into reclaim_t (v) values (2)')
                outcome['count'] = self.db.execute_sql(
                    'select count(*) from reclaim_t').fetchone()[0]
                outcome['ok'] = True
            except Exception as exc:
                outcome['ok'] = False
                outcome['error'] = repr(exc)
            finally:
                self.db.close()

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(ready.wait(timeout=2))
            key = self._backdate_worker_lease(outcome['c1'])
            self.assertEqual(self.db.close_stale(age=1), 1)
            # Reaper close on an affine connection must have been rejected.
            self.assertFalse(self.db._revoked[key].closed_by_reaper)
            proceed.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertTrue(outcome.get('ok'), outcome)
            self.assertEqual(outcome['count'], 2)
        finally:
            proceed.set()
            thread.join(timeout=5)

    def test_active_transaction_fails_and_thread_recovers(self):
        ready = threading.Event()
        proceed = threading.Event()
        outcome = {}

        def worker():
            self.db.connect()
            c1 = self.db.connection()
            outcome['c1'] = c1
            try:
                with self.db.atomic():
                    self.db.execute_sql(
                        'insert into reclaim_t (v) values (1)')
                    ready.set()
                    self.assertTrue(proceed.wait(timeout=5))
                    # Must raise the pool reclaim signal, not silently run on
                    # a replacement connection.
                    self.db.execute_sql(
                        'insert into reclaim_t (v) values (2)')
                    outcome['no_raise'] = True
            except ConnectionReclaimed as exc:
                outcome['raised'] = type(exc).__name__
                outcome['is_operational'] = isinstance(exc, OperationalError)
            except Exception as exc:
                outcome['other'] = repr(exc)
            finally:
                try:
                    self.db.close()
                    outcome['closed'] = True
                except Exception as exc:
                    outcome['close_error'] = repr(exc)
                try:
                    with self.db.atomic():
                        self.db.execute_sql(
                            'insert into reclaim_t (v) values (99)')
                    outcome['recovered'] = True
                    self.db.close()
                except Exception as exc:
                    outcome['recovery_error'] = repr(exc)

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            self.assertTrue(ready.wait(timeout=2))
            self._backdate_worker_lease(outcome['c1'])
            self.assertEqual(self.db.close_stale(age=1), 1)
            proceed.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive(), 'Worker hung.')
            self.assertEqual(outcome.get('raised'), 'ConnectionReclaimed',
                             outcome)
            self.assertTrue(outcome.get('is_operational'))
            self.assertTrue(outcome.get('closed'), outcome)
            self.assertTrue(outcome.get('recovered'), outcome)

            # The killed transaction's write (v=1) was rolled back; only the
            # post-recovery commit (v=99) persists.
            self.db.connect()
            values = [row[0] for row in self.db.execute_sql(
                'select v from reclaim_t order by v')]
            self.db.close()
            self.assertEqual(values, [99], values)
        finally:
            proceed.set()
            thread.join(timeout=5)


if __name__ == '__main__':
    unittest.main(verbosity=2)
