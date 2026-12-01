"""
Tests for configurable out-of-order migration handling.

Covers the requirements of the task/6 change:

* the pending plan identifies scripts backfilled with old numeric prefixes
  and applies or rejects them per the configured strategy;
* status output explains how the plan relates to the recorded history;
* rollback follows the true application order (history insertion order),
  including the target argument and the fake/register-only path;
* existing history tables keep working and a rejected/failed plan never
  leaves rows claiming a migration completed.

The tests are self-contained (fresh sqlite file per test class) so they do
not depend on the shared test database or on helpers in tests/migrations.py.
"""
import io
import os
import shutil
import tempfile
import unittest
from contextlib import redirect_stderr
from contextlib import redirect_stdout

from peewee import DatabaseError
from peewee import SqliteDatabase
from playhouse.migrations import MigrationError
from playhouse.migrations import OutOfOrderMigrationError
from playhouse.migrations import Runner
from playhouse.migrations import main as migrations_cli


def add_column_mig(column, table='person'):
    return (
        "from peewee import *\n"
        "def up(migrator, db):\n"
        "    migrator.migrate(\n"
        "        migrator.add_column(%r, %r, TextField(null=True)))\n"
        "def down(migrator, db):\n"
        "    migrator.migrate(migrator.drop_column(%r, %r))\n"
        % (table, column, table, column))


def table_mig(table):
    return (
        "def up(migrator, db):\n"
        "    db.execute_sql('CREATE TABLE IF NOT EXISTS %s ('\n"
        "                   'id INTEGER NOT NULL PRIMARY KEY, name TEXT)')\n"
        "def down(migrator, db):\n"
        "    db.execute_sql('DROP TABLE IF EXISTS %s')\n"
        % (table, table))


BAD_LATE_MIG = (
    "from peewee import *\n"
    "def up(migrator, db):\n"
    "    migrator.add_column('person', 'boom_col', "
    "TextField(null=True)).run()\n"
    "    db.execute_sql('select no_such_column from person')\n"
    "def down(migrator, db):\n"
    "    migrator.migrate(migrator.drop_column('person', 'boom_col'))\n")


NO_DOWN_LATE_MIG = (
    "from peewee import *\n"
    "def up(migrator, db):\n"
    "    migrator.add_column('person', 'late_nodown', "
    "TextField(null=True)).run()\n")


def run_cli(*args):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        rc = migrations_cli(list(args))
    return rc, out.getvalue(), err.getvalue()


class OutOfOrderRunnerTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.db_path = os.path.join(self.dir, 'ooo.db')
        self.db = SqliteDatabase(self.db_path)
        self.db.connect()
        self.db.execute_sql(
            'CREATE TABLE person (id INTEGER NOT NULL PRIMARY KEY, '
            'first_name TEXT, last_name TEXT)')
        self.migdir = os.path.join(self.dir, 'migrations')
        os.makedirs(self.migdir)

    def tearDown(self):
        self.db.close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def write(self, filename, body):
        with open(os.path.join(self.migdir, filename), 'w') as fh:
            fh.write(body)

    def runner(self, **kwargs):
        return Runner(self.db, self.migdir, **kwargs)

    def write_chain(self, prefix=''):
        self.write('%s0001_notes.py' % prefix, add_column_mig('notes'))
        self.write('%s0002_email.py' % prefix, add_column_mig('email'))
        self.write('%s0003_phone.py' % prefix, add_column_mig('phone'))

    def columns(self):
        return {c.name for c in self.db.get_columns('person')}

    def history_names(self):
        return self.runner().applied_order()

    # -- detection and status ---------------------------------------------

    def test_detects_backfilled_old_number(self):
        self.write_chain()
        r = self.runner()
        self.assertEqual(r.up(), ['0001_notes', '0002_email', '0003_phone'])
        # A branch merges a script numbered into the old slot.
        self.write('0001_late.py', add_column_mig('late'))

        rows = r.status()
        by_name = {m.name: m for m in rows}
        late = by_name['0001_late']
        self.assertTrue(late.late)
        self.assertTrue(late.out_of_order)
        self.assertIsNone(late.applied)
        # Applied rows carry their true application sequence.
        self.assertEqual(by_name['0001_notes'].seq, 1)
        self.assertEqual(by_name['0002_email'].seq, 2)
        self.assertEqual(by_name['0003_phone'].seq, 3)
        # The relationship is explained by the history rows that outrank it
        # numerically (including the same-prefix sibling sorted after it).
        _rows, refs = r._build_status()
        self.assertEqual(
            sorted(refs['0001_late']),
            ['0001_notes', '0002_email', '0003_phone'])
        self.assertEqual([m.name for m in r.late_migrations()],
                         ['0001_late'])
        # The inspectable plan flags the same script before execution.
        plan_rows = r.plan()
        self.assertEqual([m.name for m in plan_rows], ['0001_late'])
        self.assertTrue(plan_rows[0].late)
        # Numeric listing order is unchanged and still deterministic.
        self.assertEqual([m.name for m in rows],
                         ['0001_late', '0001_notes', '0002_email',
                          '0003_phone'])

    def test_fresh_database_has_no_out_of_order(self):
        self.write_chain()
        r = self.runner(out_of_order='reject')
        # Nothing is applied yet, so numeric order IS application order.
        self.assertEqual(r.up(), ['0001_notes', '0002_email', '0003_phone'])

    # -- reject strategy ---------------------------------------------------

    def test_reject_strategy_aborts_without_history(self):
        self.write_chain()
        r = self.runner()  # default strategy (apply) builds the history.
        r.up()
        self.write('0001_late.py', add_column_mig('late'))

        strict = self.runner(out_of_order='reject')
        with self.assertRaises(OutOfOrderMigrationError) as ctx:
            strict.up()
        self.assertIsInstance(ctx.exception, MigrationError)
        message = str(ctx.exception)
        self.assertIn('0001_late', message)
        self.assertIn('out-of-order', message)
        self.assertIn("out_of_order='reject'", message)
        self.assertIn('0002_email', message)

        # The plan was rejected before any execution/recording.
        self.assertEqual(strict.applied_order(),
                         ['0001_notes', '0002_email', '0003_phone'])
        self.assertEqual(
            len(list(strict.History.select())), 3)
        self.assertNotIn('late', self.columns())

        # The same rejection is available as a per-call override on a
        # runner configured with the permissive default.
        with self.assertRaises(MigrationError):
            r.up(out_of_order='reject')
        self.assertEqual(r.applied_order(),
                         ['0001_notes', '0002_email', '0003_phone'])

        # An explicit per-call apply overrides the strict constructor.
        self.assertEqual(
            strict.up(out_of_order='apply'), ['0001_late'])
        self.assertIn('late', self.columns())

    def test_reject_blocks_fake_registration_too(self):
        self.write_chain()
        r = self.runner()
        r.up('0002_email')  # history: 0001, 0002
        self.write('0001_late.py', add_column_mig('late'))
        strict = self.runner(out_of_order='reject')
        with self.assertRaises(MigrationError):
            strict.fake()
        # No registration landed.
        self.assertEqual(strict.applied_order(),
                         ['0001_notes', '0002_email'])
        self.assertNotIn('late', self.columns())

    def test_strategy_aliases_and_invalid_value(self):
        self.assertEqual(self.runner(out_of_order='strict').out_of_order,
                         'reject')
        self.assertEqual(self.runner(out_of_order='error').out_of_order,
                         'reject')
        self.assertEqual(self.runner(out_of_order='allow').out_of_order,
                         'apply')
        self.assertEqual(self.runner(out_of_order='APPLY').out_of_order,
                         'apply')
        self.assertEqual(self.runner(ordering='reject').out_of_order,
                         'reject')
        self.assertEqual(
            self.runner(allow_out_of_order=True).out_of_order, 'apply')
        self.assertEqual(
            self.runner(strict_order=True).out_of_order, 'reject')
        # Default stays backward compatible: branch merges are applied.
        self.assertEqual(self.runner().out_of_order, 'apply')
        with self.assertRaises(MigrationError):
            self.runner(out_of_order='bogus')

    # -- apply strategy + true-order rollback ------------------------------

    def test_apply_records_true_order_and_down_reverses_it(self):
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_late.py', add_column_mig('late'))

        applied = self.runner(out_of_order='apply').up()
        self.assertEqual(applied, ['0001_late'])
        self.assertIn('late', self.columns())
        # The late script is recorded LAST despite its low number.
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone', '0001_late'])
        by_name = {m.name: m for m in r.status()}
        self.assertEqual(by_name['0001_late'].seq, 4)
        self.assertFalse(by_name['0001_late'].late)  # now applied

        # Plain down() undoes the truly-most-recent script: the late one.
        self.assertEqual(r.down(), ['0001_late'])
        self.assertNotIn('late', self.columns())
        self.assertIn('notes', self.columns())
        self.assertIn('email', self.columns())
        self.assertIn('phone', self.columns())
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone'])

    def test_down_target_follows_application_order(self):
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_late.py', add_column_mig('late'))
        r.up(out_of_order='apply')
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone', '0001_late'])

        # Back through 0002_email in TRUE order: the late merge (applied
        # last), then 0003_phone, then the target 0002_email itself.
        self.assertEqual(r.down('0002_email'),
                         ['0001_late', '0003_phone', '0002_email'])
        columns = self.columns()
        self.assertNotIn('late', columns)
        self.assertNotIn('phone', columns)
        self.assertNotIn('email', columns)
        self.assertIn('notes', columns)
        self.assertEqual(r.applied_order(), ['0001_notes'])

        # The remaining target reverts alone.
        self.assertEqual(r.down('0001_notes'), ['0001_notes'])
        self.assertEqual(r.applied_order(), [])
        self.assertEqual(r.down(), [])

    def test_down_unknown_and_unapplied_target(self):
        self.write_chain()
        r = self.runner()
        r.up('0002_email')
        with self.assertRaises(MigrationError):
            r.down('0003_phone')   # pending, not in history
        with self.assertRaises(MigrationError):
            r.down('0009_nope')    # unknown
        self.assertEqual(r.applied_order(), ['0001_notes', '0002_email'])

    def test_down_plan_validated_before_reverting_in_ooo_order(self):
        # The newest-in-application-order script is the late merge and it
        # lacks down(); the whole revert must abort before any change.
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_late_nodown.py', NO_DOWN_LATE_MIG)
        self.assertEqual(r.up(out_of_order='apply'), ['0001_late_nodown'])

        with self.assertRaises(MigrationError):
            r.down()
        # Nothing was reverted: history and columns are intact.
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone', '0001_late_nodown'])
        columns = self.columns()
        self.assertTrue({'notes', 'email', 'phone', 'late_nodown'}
                        <= columns)

    def test_missing_file_in_ooo_revert_range_aborts(self):
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_late.py', add_column_mig('late'))
        r.up(out_of_order='apply')
        # Remove a file that the true-order revert range must traverse.
        os.remove(os.path.join(self.migdir, '0003_phone.py'))
        with self.assertRaises(MigrationError):
            r.down('0001_notes')
        # Validation precedes execution: the late script is still applied.
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone', '0001_late'])
        self.assertIn('late', self.columns())

    # -- fake / register-only ordering ------------------------------------

    def test_fake_records_in_plan_order_and_down_reverses_it(self):
        self.write('0001_t1.py', table_mig('t1'))
        self.write('0002_t2.py', table_mig('t2'))
        self.write('0003_t3.py', table_mig('t3'))
        r = self.runner()
        # Register the first two as applied without running them.
        self.assertEqual(r.fake('0002_t2'), ['0001_t1', '0002_t2'])
        self.assertEqual(r.applied_order(), ['0001_t1', '0002_t2'])

        # A late merge arrives alongside the still-pending 0003.
        self.write('0001_late.py', table_mig('t_late'))
        strict = self.runner(out_of_order='reject')
        with self.assertRaises(MigrationError):
            strict.fake()
        self.assertEqual(strict.applied_order(), ['0001_t1', '0002_t2'])

        # Apply strategy registers the pending plan in numeric order; the
        # history insertion order is what rollback uses.
        self.assertEqual(
            r.fake(), ['0001_late', '0003_t3'])
        self.assertEqual(
            r.applied_order(),
            ['0001_t1', '0002_t2', '0001_late', '0003_t3'])

        # Tables were never created by fake; the IF EXISTS down() bodies
        # still run cleanly and reversal walks the recorded order.
        self.assertEqual(r.down(), ['0003_t3'])
        self.assertEqual(r.down(), ['0001_late'])
        self.assertEqual(r.down('0001_t1'), ['0002_t2', '0001_t1'])
        self.assertEqual(r.applied_order(), [])

    # -- failure atomicity -------------------------------------------------

    def test_failed_late_script_leaves_no_completion_history(self):
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_bad.py', BAD_LATE_MIG)
        with self.assertRaises(DatabaseError):
            r.up(out_of_order='apply')
        # The failed late script has no history row; prior truthfully
        # completed migrations remain recorded.
        self.assertEqual(
            r.applied_order(),
            ['0001_notes', '0002_email', '0003_phone'])
        self.assertNotIn('boom_col', self.columns())

    def test_rejected_plan_leaves_history_untouched(self):
        # The reject gate fires after plan validation but before
        # History.create_table()/any write; with existing history the table
        # and its rows are exactly as they were.
        self.write('0001_one.py', add_column_mig('one'))
        r = self.runner()
        r.up()
        self.write('0000_old.py', add_column_mig('old'))
        strict = self.runner(out_of_order='reject')
        with self.assertRaises(MigrationError):
            strict.up()
        self.assertEqual(strict.applied_order(), ['0001_one'])
        self.assertEqual(len(list(strict.History.select())), 1)
        self.assertNotIn('old', self.columns())

    # -- existing history compatibility -----------------------------------

    def test_existing_history_works_with_new_runner_instance(self):
        self.write_chain()
        r = self.runner()
        r.up()
        self.write('0001_late.py', add_column_mig('late'))

        # A brand-new Runner over the same database/directory (e.g. a new
        # deploy process after upgrading the code) reads the existing
        # history and the implicit id ordering without any migration.
        r2 = self.runner()
        self.assertEqual(
            r2.applied_order(),
            ['0001_notes', '0002_email', '0003_phone'])
        late_row = next(m for m in r2.status() if m.name == '0001_late')
        self.assertTrue(late_row.late)
        self.assertEqual(r2.up(out_of_order='apply'), ['0001_late'])

        r3 = self.runner()
        self.assertEqual(r3.down('0002_email'),
                         ['0001_late', '0003_phone', '0002_email'])

    def test_run_convenience_passes_strategy(self):
        from playhouse.migrations import run
        self.write_chain()
        run(self.db, self.migdir)
        self.write('0001_late.py', add_column_mig('late'))
        with self.assertRaises(MigrationError):
            run(self.db, self.migdir, out_of_order='reject')
        self.assertEqual(
            run(self.db, self.migdir, out_of_order='apply'),
            ['0001_late'])


class OutOfOrderCLITestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.migdir = os.path.join(self.dir, 'migrations')
        os.makedirs(self.migdir)
        self.dbfile = os.path.join(self.dir, 'cli.db')
        self.url = 'sqlite:///%s' % self.dbfile
        # The column migrations target a pre-existing ``person`` table.
        boot = SqliteDatabase(self.dbfile)
        boot.connect()
        boot.execute_sql(
            'CREATE TABLE person (id INTEGER NOT NULL PRIMARY KEY, '
            'first_name TEXT, last_name TEXT)')
        boot.close()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def write(self, filename, body):
        with open(os.path.join(self.migdir, filename), 'w') as fh:
            fh.write(body)

    def history_names(self):
        db = SqliteDatabase(self.dbfile)
        try:
            runner = Runner(db, self.migdir)
            return runner.applied_order()
        finally:
            db.close()

    def seed_chain(self):
        self.write('0001_notes.py', add_column_mig('notes'))
        self.write('0002_email.py', add_column_mig('email'))
        self.write('0003_phone.py', add_column_mig('phone'))
        rc, out, err = run_cli(self.url, 'up', '-d', self.migdir)
        self.assertEqual(rc, 0, err)
        self.write('0001_late.py', add_column_mig('late'))

    def test_cli_status_explains_relationship(self):
        self.seed_chain()
        rc, out, err = run_cli(self.url, 'status', '-d', self.migdir)
        self.assertEqual(rc, 1)  # pending gates the exit code
        self.assertIn('[!] 0001_late', out)
        self.assertIn('OUT-OF-ORDER', out)
        self.assertIn('0002_email', out)
        self.assertIn('0003_phone', out)
        # Applied rows show their true application sequence.
        self.assertIn('[x] 0001_notes  (#1 applied)', out)
        self.assertIn('[x] 0003_phone  (#3 applied)', out)
        self.assertIn('out-of-order migration(s) found', out)
        self.assertEqual(err, '')

    def test_cli_reject_flag(self):
        self.seed_chain()
        rc, out, err = run_cli(self.url, 'up', '-d', self.migdir,
                               '--out-of-order', 'reject')
        self.assertEqual(rc, 2)
        self.assertIn('error:', err)
        self.assertIn('out-of-order', err)
        self.assertIn('0001_late', err)
        # Nothing was recorded.
        self.assertEqual(
            self.history_names(),
            ['0001_notes', '0002_email', '0003_phone'])

    def test_cli_strict_alias_flag(self):
        self.seed_chain()
        rc, out, err = run_cli(self.url, 'up', '-d', self.migdir,
                               '--strict-order')
        self.assertEqual(rc, 2)
        self.assertIn('refusing to apply', err)

    def test_cli_apply_flag_and_true_order_down(self):
        self.seed_chain()
        rc, out, err = run_cli(self.url, 'up', '-d', self.migdir,
                               '--out-of-order', 'apply')
        self.assertEqual(rc, 0, err)
        self.assertIn('applied: 0001_late', out)
        self.assertEqual(
            self.history_names(),
            ['0001_notes', '0002_email', '0003_phone', '0001_late'])

        # Default down() reverts the last-applied late script first.
        rc, out, err = run_cli(self.url, 'down', '-d', self.migdir)
        self.assertEqual(rc, 0, err)
        self.assertIn('reverted: 0001_late', out)
        self.assertEqual(
            self.history_names(),
            ['0001_notes', '0002_email', '0003_phone'])

    def test_cli_config_reject_key(self):
        self.seed_chain()
        conf = os.path.join(self.dir, 'pw.conf')
        with open(conf, 'w') as fh:
            fh.write('database = %s\n'
                     'directory = %s\n'
                     'out_of_order = reject\n' % (self.url, self.migdir))
        rc, out, err = run_cli('-c', conf, 'up')
        self.assertEqual(rc, 2)
        self.assertIn('out-of-order', err)
        # The recognized key produces no unknown-key warning.
        self.assertNotIn('unknown key', err)

    def test_cli_config_hyphen_apply_key(self):
        self.seed_chain()
        conf = os.path.join(self.dir, 'pw-hyphen.conf')
        with open(conf, 'w') as fh:
            fh.write('database = %s\n'
                     'directory = %s\n'
                     'out-of-order = apply\n' % (self.url, self.migdir))
        rc, out, err = run_cli('-c', conf, 'up')
        self.assertEqual(rc, 0, err)
        self.assertIn('applied: 0001_late', out)
        self.assertNotIn('unknown key', err)


if __name__ == '__main__':
    unittest.main()
