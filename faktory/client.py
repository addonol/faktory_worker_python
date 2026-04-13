import typing
import uuid
import json
from ._proto import Connection
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class Client:
    is_connected = False

    def __init__(self, faktory=None, connection=None, **kwargs):
        self.faktory = connection or Connection(faktory, **kwargs)

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *args):
        self.disconnect()

    def connect(self):
        self.is_connected = self.faktory.connect()
        return self.is_connected

    def disconnect(self):
        self.faktory.disconnect()
        self.is_connected = False

    def queue(
        self,
        task: str,
        args: typing.Iterable = None,
        queue: str = "default",
        priority: int = 5,
        jid: str = None,
        custom=None,
        reserve_for=None,
        at=None,
        retry=5,
        backtrace=0,
    ):
        was_connected = self.is_connected
        if not self.is_connected:
            # connect if we are not already connected
            self.connect()

        if not task:
            raise ValueError("Empty task name")

        if not queue:
            raise ValueError("Empty queue name")

        if not jid:
            jid = self.random_job_id()

        if args is None:
            args = ()

        request = {"jid": jid, "queue": queue, "jobtype": task, "priority": priority}

        if custom is not None:
            request["custom"] = custom

        if args is not None:
            if not isinstance(
                args, (typing.Iterator, typing.Set, typing.List, typing.Tuple)
            ):
                raise ValueError(
                    "Argument `args` must be an iterator, generator, list, tuple or a set"
                )

            request["args"] = list(args)

        if reserve_for is not None:
            request["reserve_for"] = reserve_for

        if at is not None:
            request["at"] = at

        request["retry"] = retry
        request["backtrace"] = backtrace

        self.faktory.reply("PUSH", request)
        ok = next(self.faktory.get_message())

        if not was_connected:
            self.disconnect()

        return ok == "OK"

    def random_job_id(self) -> str:
        return uuid.uuid4().hex

    def _build_job_payload(
        self, task: str, args: Optional[typing.Iterable] = None, **kwargs: typing.Any
    ) -> typing.Dict[str, typing.Any]:
        """Constructs a standardized Faktory job dictionary.

        Args:
            task: The name of the function/worker to execute.
            args: An iterable of arguments for the task. Defaults to None.
            **kwargs: Optional job parameters including 'jid', 'queue',
                'priority', 'reserve_for', 'at', 'retry', 'backtrace', 'custom'.

        Returns:
            A dictionary containing the formatted job payload ready for Faktory.
        """
        return {
            "jid": kwargs.get("jid") or self.random_job_id(),
            "queue": kwargs.get("queue", "default"),
            "jobtype": task,
            "priority": kwargs.get("priority", 5),
            "args": list(args) if args is not None else [],
            "reserve_for": kwargs.get("reserve_for"),
            "at": kwargs.get("at"),
            "retry": kwargs.get("retry", 5),
            "backtrace": kwargs.get("backtrace", 0),
            "custom": kwargs.get("custom"),
        }

    def push_bulk(
        self, jobs: typing.List[typing.Dict[str, typing.Any]], chunk_size: int = 1000
    ) -> bool:
        """Pushes multiple job payloads to Faktory using the PUSHB command.

        This method handles connection management and splits the job list into
        manageable chunks to optimize network performance and memory usage.

        Args:
            jobs: A list of job dictionaries (created via _build_job_payload).
            chunk_size: The number of jobs to send per PUSHB command.
                Defaults to 1000.

        Returns:
            True if all chunks were successfully accepted by the server ('{}'),
            False otherwise.

        Raises:
            socket.error: If a network communication error occurs.
        """
        if not jobs:
            return True

        was_connected = self.is_connected
        if not self.is_connected:
            self.connect()

        try:
            for i in range(0, len(jobs), chunk_size):
                chunk = jobs[i : i + chunk_size]

                json_payload = json.dumps(chunk)

                self.faktory.reply("PUSHB", json_payload)

                # Faktory PUSHB success response is an empty JSON object '{}'
                response = next(self.faktory.get_message())
                if response != "{}":
                    logger.error("Faktory PUSHB rejected: %s", response)
                    return False
            return True
        finally:
            if not was_connected:
                self.disconnect()
