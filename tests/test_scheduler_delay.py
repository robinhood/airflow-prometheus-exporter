from datetime import datetime, timedelta, timezone
from unittest import TestCase
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from airflow_prometheus_exporter import prometheus_exporter as exporter


class SchedulerDelayTest(TestCase):
    def test_latest_start_per_queue(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        table = exporter.TaskInstance.__table__
        table.create(engine)
        now = datetime(2020, 1, 1, tzinfo=timezone.utc)

        def add(task, queue, start, wait, dag=exporter.CANARY_DAG):
            queued = start - timedelta(seconds=wait) if wait is not None else None
            engine.execute(table.insert().values(
                dag_id=dag, task_id=task, queue=queue, execution_date=now,
                start_date=start, queued_dttm=queued, pool="default_pool",
            ))

        add("old", "a", now - timedelta(minutes=1), 90)
        add("one", "a", now, 2)
        add("two", "a", now, 5)
        add("unqueued", "a", now, None)
        add("other", "a", now, 20, dag="another_dag")
        add("single", "b", now, 3)

        with patch.object(exporter, "Session", sessionmaker(bind=engine)()):
            rows = exporter.get_task_scheduler_delay()

        self.assertEqual(len(rows), 2)
        self.assertCountEqual(
            [(row.queue, (row.start_date - row.queued_dttm).total_seconds())
             for row in rows],
            [("a", 5), ("b", 3)],
        )
