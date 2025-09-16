"""
Run tracker utility to manage ETL pipeline execution timestamps.
"""
from datetime import datetime, timezone
from typing import Optional
from .postgres_db import PostgresDB


class RunTracker:
    """Manages tracking of ETL pipeline execution timestamps."""

    def __init__(self, db: PostgresDB):
        self.db = db
        self._ensure_table_exists()

    def _ensure_table_exists(self):
        """Create the run_tracker table if it doesn't exist."""
        try:
            # Check if table exists by trying to select from it
            self.db.select('run_tracker')
        except Exception:
            # Table doesn't exist, create it
            with self.db.conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS run_tracker (
                        id SERIAL PRIMARY KEY,
                        pipeline_name VARCHAR(100) UNIQUE NOT NULL,
                        last_successful_run TIMESTAMP WITH TIME ZONE,
                        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                    )
                """)

    def get_last_successful_run(self, pipeline_name: str = "webex_etl") -> Optional[datetime]:
        """
        Get the timestamp of the last successful run.

        Args:
            pipeline_name: Name of the pipeline (default: "webex_etl")

        Returns:
            datetime object of last successful run, or None if no previous run
        """
        try:
            result = self.db.select('run_tracker', where={'pipeline_name': pipeline_name})
            if result and result[0]['last_successful_run']:
                return result[0]['last_successful_run']
            return None
        except Exception:
            return None

    def update_last_successful_run(self, pipeline_name: str = "webex_etl", timestamp: Optional[datetime] = None):
        """
        Update the timestamp of the last successful run.

        Args:
            pipeline_name: Name of the pipeline (default: "webex_etl")
            timestamp: Timestamp to set (default: current time)
        """
        if timestamp is None:
            timestamp = datetime.now(timezone.utc)

        try:
            # Try to update existing record
            existing = self.db.select('run_tracker', where={'pipeline_name': pipeline_name})
            if existing:
                self.db.update(
                    'run_tracker',
                    {'last_successful_run': timestamp, 'updated_at': timestamp},
                    {'pipeline_name': pipeline_name}
                )
            else:
                # Insert new record
                self.db.insert('run_tracker', {
                    'pipeline_name': pipeline_name,
                    'last_successful_run': timestamp,
                    'created_at': timestamp,
                    'updated_at': timestamp
                })
        except Exception as e:
            raise Exception(f"Failed to update last successful run: {str(e)}")

    def get_default_from_time(self) -> str:
        """
        Get a default 'from' time for the first run (7 days ago).

        Returns:
            ISO format timestamp string
        """
        from datetime import timedelta
        default_time = datetime.now(timezone.utc) - timedelta(days=7)
        return default_time.isoformat()
