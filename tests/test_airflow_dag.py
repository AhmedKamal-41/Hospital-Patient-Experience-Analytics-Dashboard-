"""Run in the Airflow environment with python -m unittest tests.test_airflow_dag."""

import os
import subprocess
import sys
import unittest
from datetime import timedelta
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


@unittest.skipUnless(find_spec("airflow"), "Run in the separate Airflow environment")
class WarehouseDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from dags.hospital_warehouse import dag

        cls.dag = dag

    def test_weekly_refresh_runs_in_order_with_bounded_retries(self):
        self.assertEqual(self.dag.schedule, "0 6 * * 1")
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.dagrun_timeout, timedelta(hours=4))
        expected = ["fetch", "load", "build", "verify"]
        self.assertCountEqual(self.dag.task_ids, expected)
        parents = set()
        for stage in expected:
            task = self.dag.get_task(stage)
            self.assertEqual(task.upstream_task_ids, parents)
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.execution_timeout, timedelta(minutes=46))
            self.assertFalse(task.do_xcom_push)
            parents = {stage}

    def test_invokes_warehouse_in_worker_root_and_propagates_failures(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "src").mkdir()
            (root / "src/__init__.py").touch()
            (root / "src/warehouse.py").write_text(
                "import os, sys\n"
                "from pathlib import Path\n"
                "assert os.environ['WAREHOUSE_TEST_SETTING'] == 'inherited'\n"
                "with Path('trace').open('a') as output:\n"
                "    print(*sys.argv[1:], file=output)\n"
                "if sys.argv[1] == 'verify':\n"
                "    print('private detail', file=sys.stderr)\n"
                "    sys.exit(7)\n",
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                HOSPITAL_ROOT=directory,
                HOSPITAL_PYTHON=sys.executable,
                WAREHOUSE_TEST_SETTING="inherited",
            ):
                for stage in ("fetch", "load", "build"):
                    task = self.dag.get_task(stage)
                    task.python_callable(*task.op_args)
                verify = self.dag.get_task("verify")
                with self.assertRaises(subprocess.CalledProcessError) as raised:
                    verify.python_callable(*verify.op_args)
            self.assertEqual(raised.exception.returncode, 7)
            self.assertIsNone(raised.exception.stderr)
            self.assertEqual(
                (root / "trace").read_text(encoding="utf-8").splitlines(),
                ["fetch", "load", "build", "verify"],
            )
