from unittest.mock import MagicMock
from faktory.client import Client
from faktory._proto import Connection
import json
import typing
import pytest


@pytest.fixture
def conn() -> Connection:
    """Mocked Connection object for protocol testing."""
    mock_conn = MagicMock(spec=Connection)
    mock_conn.connect = MagicMock(return_value=True)
    mock_conn.disconnect = MagicMock(return_value=None)
    mock_conn.reply = MagicMock(return_value=None)
    mock_conn.get_message = MagicMock(return_value=iter(["OK"]))
    return mock_conn


@pytest.fixture
def client(conn) -> Client:
    """Faktory Client fixture initialized with a mocked connection."""
    return Client(connection=conn)


class TestClientPushBulk:
    """Tests the high-performance PUSHB (batch) functionality.

    This suite validates the implementation of the Faktory PUSHB protocol,
    ensuring that the client correctly handles JSON serialization, network
    chunking, connection lifecycle, and server-side errors.
    """

    def test_can_push_bulk_jobs(self, client: Client):
        """Verifies that multiple jobs are correctly serialized and sent.

        Ensures the command is 'PUSHB' and the payload is a valid JSON string
        containing all job dictionaries.
        """
        client.faktory.get_message = MagicMock(return_value=iter(["{}"]))

        mock_reply = typing.cast(MagicMock, client.faktory.reply)

        jobs = [
            client._build_job_payload("test_task", args=(1,)),
            client._build_job_payload("test_task", args=(2,)),
        ]

        was_successful = client.push_bulk(jobs)

        assert was_successful is True

        mock_reply.assert_called_once()

        args, _ = mock_reply.call_args
        assert args[0] == "PUSHB"

        parsed_payload = json.loads(args[1])
        assert len(parsed_payload) == 2

    def test_push_bulk_handles_chunking(self, client: Client):
        """Verifies that large job lists are split into multiple network calls.

        Validates that the chunk_size parameter is respected and that each
        batch starts at the correct index.
        """
        client.faktory.get_message = MagicMock(return_value=iter(["{}", "{}", "{}"]))

        mock_reply = typing.cast(MagicMock, client.faktory.reply)

        jobs = [client._build_job_payload("task", args=(i,)) for i in range(5)]

        was_successful = client.push_bulk(jobs, chunk_size=2)

        assert was_successful is True
        assert mock_reply.call_count == 3

        args, _ = mock_reply.call_args_list[1]

        assert args[0] == "PUSHB"
        second_payload = json.loads(args[1])

        assert second_payload[0]["args"] == [2]

    def test_push_bulk_fails_on_server_error(self, client: Client):
        """Ensures the method returns False when Faktory rejects a batch.

        Tests the scenario where the server returns an error string instead
        of the expected empty JSON object '{}'.
        """
        client.faktory.get_message = MagicMock(
            return_value=iter(["ERR invalid format"])
        )

        jobs = [client._build_job_payload("task")]
        was_successful = client.push_bulk(jobs)

        assert was_successful is False

    def test_push_bulk_manages_state_correctly(self, client: Client):
        """Validates automatic connection and disconnection.

        Ensures that push_bulk opens a connection if needed and always
        restores the client to a disconnected state.
        """
        client.faktory.get_message = MagicMock(return_value=iter(["{}"]))
        mock_connect = typing.cast(MagicMock, client.faktory.connect)
        mock_disconnect = typing.cast(MagicMock, client.faktory.disconnect)

        assert client.is_connected is False

        client.push_bulk([{"jid": "1"}])

        mock_connect.assert_called_once()
        mock_disconnect.assert_called_once()
        assert client.is_connected is False

    def test_push_bulk_stops_on_first_error(self, client: Client):
        """Ensures that the process halts immediately after a batch failure.

        If a chunk in the middle of the list fails, subsequent chunks should
        not be sent to avoid inconsistent states.
        """
        client.faktory.get_message = MagicMock(return_value=iter(["{}", "ERR"]))
        mock_reply = typing.cast(MagicMock, client.faktory.reply)

        jobs = [client._build_job_payload("task") for _ in range(4)]

        was_successful = client.push_bulk(jobs, chunk_size=2)

        assert was_successful is False
        assert mock_reply.call_count == 2

    def test_push_bulk_short_circuits_on_empty_list(self, client: Client):
        """Verifies that no network overhead occurs for empty job lists."""

        mock_connect = typing.cast(MagicMock, client.faktory.connect)
        mock_reply = typing.cast(MagicMock, client.faktory.reply)

        was_successful = client.push_bulk([])

        assert was_successful is True
        mock_connect.assert_not_called()
        mock_reply.assert_not_called()

    def test_push_bulk_closes_connection_on_exception(self, client: Client):
        """Ensures resource cleanup even during critical network failures.

        Guarantees that disconnect is called via a 'finally' block when
        a socket error occurs mid-dispatch.
        """
        mock_reply = typing.cast(MagicMock, client.faktory.reply)
        mock_reply.side_effect = OSError("Connection lost")

        mock_disconnect = typing.cast(MagicMock, client.faktory.disconnect)

        jobs = [client._build_job_payload("task")]

        with pytest.raises(OSError):
            client.push_bulk(jobs)

        mock_disconnect.assert_called_once()
        assert client.is_connected is False
