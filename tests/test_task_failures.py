from unittest import TestCase
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from airflow_prometheus_exporter import prometheus_exporter as exporter


class TaskFailureTest(TestCase):
    def test_iteration_leaves_connection_in_pool(self):
        engine = create_engine("sqlite://", poolclass=QueuePool)
        self.addCleanup(engine.dispose)
        exporter.DagModel.__table__.create(engine)
        exporter.TaskFail.__table__.create(engine)
        session = sessionmaker(bind=engine)()
        self.addCleanup(session.close)

        with patch.object(exporter, "Session", session):
            rows = exporter.get_task_failure_counts()
            self.assertEqual(list(rows), [])
            self.assertEqual(engine.pool.checkedout(), 0)
