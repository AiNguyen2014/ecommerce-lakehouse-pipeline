"""Installed Airflow 3 timetable and isolated CLI entrypoint, no website requests."""
from datetime import timedelta
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from airflow.timetables.base import TimeRestriction
import phucanh_observation_pilot as pilot
from crawler_orchestration import Settings


class ObservationDagTests(unittest.TestCase):
    def test_exactly_three_events_shared_pool_no_retries(self):
        restriction = TimeRestriction(earliest=pilot.EVENTS[0], latest=pilot.EVENTS[-1], catchup=True)
        last = None
        dates = []
        for _ in range(4):
            info = pilot.dag.timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
            if info is None:
                break
            dates.append(info.run_after)
            last = info.data_interval
        self.assertEqual(dates, pilot.EVENTS)
        task = pilot.dag.get_task('observe_cohort')
        self.assertEqual(task.pool, 'crawler_serial')
        self.assertEqual(task.retries, 0)
        self.assertEqual(task.execution_timeout, timedelta(minutes=7))

    def test_task_invokes_only_fixed_profile_stage_and_rejects_other_dates(self):
        task = pilot.dag.get_task('observe_cohort')
        with patch.object(pilot, 'get_current_context', return_value={'data_interval_end': pilot.EVENTS[1]}), \
             patch.object(pilot, 'stream_process', return_value={'status': 'success'}) as child:
            self.assertEqual(task.python_callable(), {'status': 'success'})
            command = child.call_args.args[0]
            self.assertEqual(command[-2:], ['--hours', '48'])
            self.assertIn('src.observation', command)
            self.assertTrue(any('ui_20261013_airflow/baseline.json' in x for x in command))
        with patch.object(pilot, 'get_current_context', return_value={'data_interval_end': pilot.EVENTS[0].subtract(hours=1)}), \
             patch.object(pilot, 'stream_process') as child:
            with self.assertRaises(ValueError): task.python_callable()
            child.assert_not_called()

    def test_observation_module_help_works_in_clean_child_environment(self):
        settings = Settings.from_env()
        result = subprocess.run([settings.python_executable, '-B', '-m', 'src.observation', '--help'],
                                cwd=settings.crawler_root / 'phucanh', capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('--hours', result.stdout)
