"""
Output sink implementations.

Provides durable, idempotent output sinks for attributed page views.
"""

import json
import os
from typing import Set

from processor.interfaces import OutputRecord, Sink


class FileSink(Sink):
    """
    Append-only file sink with deduplication.

    TODO: Implement durable file writes with idempotency.

    Key requirements:
    - Append to file atomically
    - Use event_id for deduplication
    - Flush to disk before returning
    - Be safe for concurrent writes if needed
    """

    def __init__(self, output_path: str):
        """
        Initialize file sink.

        Args:
            output_path: Path to output file
        """
        self.output_path = output_path
        self.seen_ids: Set[str] = set()

        # TODO: Initialize file handle
        # Consider: Create parent directories if needed
        pass

    def write(self, record: OutputRecord) -> None:
        """
        Write record to file.

        Args:
            record: Output record to write

        TODO: Implement write logic
        - Check for duplicates using event_id
        - Append JSON line to file
        - Don't flush yet (batch flushes)
        """
        pass

    def flush(self) -> None:
        """
        Ensure all writes are durable.

        TODO: Implement flush
        - Call fsync to ensure disk write
        - This must complete before offset commit
        """
        pass


class SQLiteSink(Sink):
    """
    SQLite sink with unique constraints for exactly-once.

    TODO (Optional): Implement SQLite sink for transactional writes.

    Advantages:
    - Atomic writes via transactions
    - Unique constraint on event_id prevents duplicates
    - Can batch multiple records in one transaction
    """

    def __init__(self, db_path: str):
        """
        Initialize SQLite sink.

        Args:
            db_path: Path to SQLite database
        """
        self.db_path = db_path
        # TODO: Create table with unique constraint on event_id
        pass

    def write(self, record: OutputRecord) -> None:
        """
        Write record to database.

        TODO: Implement write with upsert
        """
        pass

    def flush(self) -> None:
        """
        Commit transaction.

        TODO: Implement transaction commit
        """
        pass
