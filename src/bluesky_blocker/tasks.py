"""Operations that the worker carries out for a caller that does not wait.

A caller, such as a web server, adds a task and reads its result later. The worker reads the
account once for all tasks that wait. Each task and its result are one transaction, so a worker
that is killed never carries out a task twice.
"""

import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime

from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.documents import Document, make_outcome_document
from bluesky_blocker.errors import make_error_document
from bluesky_blocker.jobs import JobError
from bluesky_blocker.ledger import TaskStatus, UnknownTaskError, transaction
from bluesky_blocker.operations import (
    CollectRequest,
    CurrentLists,
    NewAccounts,
    PreviewRequest,
    Request,
    ResumeRequest,
    RevertRequest,
    StartRequest,
    carry_out,
    check_request,
)

# The names are stored in the ledger.
_REQUEST_TYPES: dict[str, type[Request]] = {
    "preview": PreviewRequest,
    "collect": CollectRequest,
    "start": StartRequest,
    "resume": ResumeRequest,
    "revert": RevertRequest,
}
_NAMES = {request_type: name for name, request_type in _REQUEST_TYPES.items()}


@dataclass(frozen=True, kw_only=True)
class Task:
    """A task as its caller sees it. Only a finished one has a result or an error."""

    task_id: int
    operation: str
    status: TaskStatus
    result: Document | None
    error: Document | None
    created_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True, kw_only=True)
class PendingTask:
    """A task that the worker has not carried out yet."""

    task_id: int
    request: Request


def add_task(connection: sqlite3.Connection, request: Request, now: datetime) -> int:
    """Leave a request to the worker, and return the ID of the task.

    Raises CandidatesError or JobError, and adds nothing, if the request would fail anyway.
    """
    with transaction(connection):
        check_request(connection, request)
        cursor = connection.execute(
            "INSERT INTO tasks (operation, arguments, status, created_at) VALUES (?, ?, ?, ?)",
            (
                _NAMES[type(request)],
                json.dumps(asdict(request)),
                TaskStatus.PENDING,
                to_microseconds(now),
            ),
        )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def read_task(connection: sqlite3.Connection, task_id: int) -> Task:
    """Return a task. Raises UnknownTaskError if there is no such task."""
    row = connection.execute(
        """
        SELECT operation, status, result, error, created_at, finished_at
        FROM tasks WHERE id = ?
        """,
        (task_id,),
    ).fetchone()
    if row is None:
        raise UnknownTaskError(f"there is no task {task_id}")
    operation, status, result, error, created_at, finished_at = row
    return Task(
        task_id=task_id,
        operation=operation,
        status=TaskStatus(status),
        result=None if result is None else json.loads(result),
        error=None if error is None else json.loads(error),
        created_at=from_microseconds(created_at),
        finished_at=None if finished_at is None else from_microseconds(finished_at),
    )


def make_task_document(task: Task) -> Document:
    """Describe a task as a JSON document. Its result is the document of the command."""
    return {
        "task_id": task.task_id,
        "operation": task.operation,
        "status": task.status,
        "result": task.result,
        "error": task.error,
        "created_at": task.created_at.isoformat(),
        "finished_at": None if task.finished_at is None else task.finished_at.isoformat(),
    }


def has_pending_tasks(connection: sqlite3.Connection) -> bool:
    """Say whether a task waits for the worker."""
    row = connection.execute("SELECT 1 FROM tasks WHERE status = 'pending' LIMIT 1").fetchone()
    return row is not None


def read_pending_tasks(connection: sqlite3.Connection) -> list[PendingTask]:
    """Return the tasks that wait for the worker, in the order in which they were added."""
    rows = connection.execute(
        "SELECT id, operation, arguments FROM tasks WHERE status = 'pending' ORDER BY id"
    ).fetchall()
    return [
        PendingTask(task_id=task_id, request=_REQUEST_TYPES[operation](**json.loads(arguments)))
        for task_id, operation, arguments in rows
    ]


def carry_out_task(
    connection: sqlite3.Connection,
    task: PendingTask,
    current: CurrentLists,
    now: datetime,
    *,
    accounts: NewAccounts,
    maximum_job_size: int,
) -> str | None:
    """Do what a task asks for, and save its result or its error.

    Return the name of the error, or None if the task succeeded.
    """
    with transaction(connection):
        try:
            outcome = carry_out(
                connection,
                task.request,
                current,
                now,
                accounts=accounts,
                maximum_job_size=maximum_job_size,
            )
        except (CandidatesError, JobError) as error:
            return fail_task(connection, task.task_id, error, now)
        connection.execute(
            """
            UPDATE tasks SET status = 'done', arguments = NULL, result = ?, finished_at = ?
            WHERE id = ?
            """,
            (
                json.dumps(make_outcome_document(task.request, outcome)),
                to_microseconds(now),
                task.task_id,
            ),
        )
    return None


def fail_task(connection: sqlite3.Connection, task_id: int, error: Exception, now: datetime) -> str:
    """Save one of the USER_ERRORS as the end of a task, and return its name."""
    document = make_error_document(error)
    connection.execute(
        """
        UPDATE tasks SET status = 'failed', arguments = NULL, error = ?, finished_at = ?
        WHERE id = ?
        """,
        (json.dumps(document), to_microseconds(now), task_id),
    )
    return str(document["name"])
