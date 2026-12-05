import unittest
from unittest.mock import MagicMock,patch
from app import writer

class WriterMetricTests(unittest.TestCase):
    def message(self):
        return dict(transaction_id='metric-test',score=.9,fraud_flag=1,model_version='test-v1',us_state='TX',merch='test',cat_id='grocery')

    def test_duplicate_does_not_inflate_committed_metrics(self):
        connection=MagicMock()
        connection.__enter__.return_value.execute.return_value.fetchone.return_value=None
        count=writer.WRITTEN._value.get()
        flagged=writer.FLAGS._value.get()
        with patch('app.writer.psycopg.connect',return_value=connection):writer.write(self.message())
        self.assertEqual(writer.WRITTEN._value.get(),count)
        self.assertEqual(writer.FLAGS._value.get(),flagged)

    def test_failed_commit_does_not_increment_metrics(self):
        connection=MagicMock()
        connection.__exit__.side_effect=RuntimeError('commit failed')
        count=writer.WRITTEN._value.get()
        with patch('app.writer.psycopg.connect',return_value=connection):
            with self.assertRaises(RuntimeError):writer.write(self.message())
        self.assertEqual(writer.WRITTEN._value.get(),count)
