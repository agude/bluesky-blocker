"""Operations that the worker carries out for a caller that does not wait.

A caller, such as a web server, adds a task and reads its result later. The worker reads the
account once for all tasks that wait. Each task and its result are one transaction, so a worker
that is killed never carries out a task twice.
"""

import json
import sqlite3
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.documents import Document, make_outcome_document
from bluesky_blocker.errors import make_error_document
from bluesky_blocker.jobs import JobError
from bluesky_blocker.ledger import TaskStatus, UnknownTaskError, transaction
from bluesky_blocker.operations import (
    CollectPostsRequest,
    CollectRequest,
    CurrentLists,
    NewAccounts,
    PreviewRequest,
    Request,
    RerunRequest,
    ResumeRequest,
    RevertRequest,
    StartRequest,
    carry_out,
    check_input,
    check_job,
)

# The names are stored in the ledger.
_REQUEST_TYPES: dict[str, type[Request]] = {
    "preview": PreviewRequest,
    "collect": CollectRequest,
    "collect_posts": CollectPostsRequest,
    "rerun": RerunRequest,
    "start": StartRequest,
    "resume": ResumeRequest,
    "revert": RevertRequest,
}
_NAMES = {request_type: name for name, request_type in _REQUEST_TYPES.items()}

_SELECT_TASKS = """
    SELECT id, operation, request, status, progress, result, error, created_at, finished_at
    FROM tasks
"""


class TaskStep(StrEnum):
    """What the worker does for a pending task. The values are stored in the ledger."""

    COLLECTING = "collecting"
    LISTING = "listing"


@dataclass(frozen=True, kw_only=True)
class TaskProgress:
    """How far a task is: the accounts found, or the follows and blocks of the user read."""

    step: TaskStep
    count: int


@dataclass(frozen=True, kw_only=True)
class Task:
    """A task as its caller sees it. Only a finished one has a result or an error."""

    task_id: int
    operation: str
    # What was asked for, without the list of a preview. None for a task of an older version.
    request: Document | None
    status: TaskStatus
    # None if the worker has not begun, and after the end.
    progress: TaskProgress | None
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
    # Before the transaction, so that a long list does not hold the ledger's write lock.
    check_input(request)
    arguments = asdict(request)
    shown_arguments = {name: value for name, value in arguments.items() if name != "text"}
    argument_text = json.dumps(arguments)
    with transaction(connection):
        check_job(connection, request)
        cursor = connection.execute(
            """
            INSERT INTO tasks (operation, arguments, request, status, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                _NAMES[type(request)],
                argument_text,
                json.dumps(shown_arguments),
                TaskStatus.PENDING,
                to_microseconds(now),
            ),
        )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def read_task(connection: sqlite3.Connection, task_id: int) -> Task:
    """Return a task. Raises UnknownTaskError if there is no such task."""
    row = connection.execute(f"{_SELECT_TASKS} WHERE id = ?", (task_id,)).fetchone()
    if row is None:
        raise UnknownTaskError(f"there is no task {task_id}")
    return _make_task(row)


def list_tasks(connection: sqlite3.Connection, limit: int) -> list[Task]:
    """Return the newest tasks, the newest first. All that still wait are there, at any age."""
    rows = connection.execute(
        f"""
        {_SELECT_TASKS}
        WHERE status = 'pending' OR id IN (SELECT id FROM tasks ORDER BY id DESC LIMIT ?)
        ORDER BY id DESC
        """,
        (limit,),
    )
    return [_make_task(row) for row in rows]


def _make_task(row: tuple[Any, ...]) -> Task:
    task_id, operation, request, status, progress, result, error, created_at, finished_at = row
    return Task(
        task_id=task_id,
        operation=operation,
        request=None if request is None else json.loads(request),
        status=TaskStatus(status),
        progress=None if progress is None else _parse_progress(progress),
        result=None if result is None else json.loads(result),
        error=None if error is None else json.loads(error),
        created_at=from_microseconds(created_at),
        finished_at=None if finished_at is None else from_microseconds(finished_at),
    )


def _parse_progress(text: str) -> TaskProgress:
    values = json.loads(text)
    return TaskProgress(step=TaskStep(values["step"]), count=values["count"])


def save_progress(
    connection: sqlite3.Connection, task_ids: Iterable[int], progress: TaskProgress
) -> None:
    """Show how far the worker is with tasks. A killed worker leaves it, and begins again."""
    text = json.dumps(asdict(progress))
    with transaction(connection):
        connection.executemany(
            "UPDATE tasks SET progress = ? WHERE id = ? AND status = 'pending'",
            ((text, task_id) for task_id in task_ids),
        )


def make_task_document(task: Task) -> Document:
    """Describe a task as a JSON document. Its result is the document of the command."""
    return {
        "task_id": task.task_id,
        "operation": task.operation,
        "request": task.request,
        "status": task.status,
        "progress": None if task.progress is None else asdict(task.progress),
        "result": task.result,
        "error": task.error,
        "created_at": task.created_at.isoformat(),
        "finished_at": None if task.finished_at is None else task.finished_at.isoformat(),
    }


def make_tasks_document(tasks: Iterable[Task]) -> Document:
    """Describe several tasks."""
    return {"tasks": [make_task_document(task) for task in tasks]}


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
        PendingTask(task_id=task_id, request=_load_request(operation, arguments))
        for task_id, operation, arguments in rows
    ]


def _load_request(operation: str, arguments_text: str) -> Request:
    arguments = json.loads(arguments_text)
    if operation == "collect_posts" and "urls" in arguments:
        arguments["urls"] = tuple(arguments["urls"])
    return _REQUEST_TYPES[operation](**arguments)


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
            UPDATE tasks
            SET status = 'done', arguments = NULL, progress = NULL, result = ?, finished_at = ?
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
        UPDATE tasks
        SET status = 'failed', arguments = NULL, progress = NULL, error = ?, finished_at = ?
        WHERE id = ?
        """,
        (json.dumps(document), to_microseconds(now), task_id),
    )
    return str(document["name"])
