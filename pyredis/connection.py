import socket
from typing import Union

from .errors import (
    RedisConnectionError,
    RedisProtocolError,
    RedisCommandError,
    RedisWrongTypeError
)


RespValue = Union[str, int, None, list["RespValue"]]
"""Type alias for values that can be returned by the RESP2 protocol."""


class Connection:
    """
    Manages a TCP connection to a Redis server and handles RESP2
    protocol encoding and decoding.

    Maintains an internal byte buffer to handle partial reads from
    the socket, ensuring complete responses are always parsed correctly
    regardless of how TCP fragments the data.

    This class is not thread-safe. For concurrent usage, each thread
    should have its own Connection instance, typically managed via a
    ConnectionPool.
    """

    def __init__(
        self,
        host: str,
        port: int,
        connect_timeout_secs: float,
        read_timeout_secs: float,
    ):
        """
        Initialize and immediately establish a TCP connection to Redis.

        Args:
            host: Redis server hostname or IP address.
            port: Redis server port.
            connect_timeout_secs: Seconds to wait when establishing the
                TCP connection before raising a timeout.
            read_timeout_secs: Seconds to wait for data from the server
                during a read before raising a timeout.

        Raises:
            RedisConnectionError: If the connection attempt times out.
        """
        self._host = host
        self._port = port
        self._connect_timeout_secs: float = connect_timeout_secs
        self._read_timeout_secs: float = read_timeout_secs
        self._buffer: bytearray = bytearray()
        self._sock: socket.socket | None = None
        self.connect()

    def connect(self):
        """
        Establish a TCP connection to the Redis server.

        A no-op if the connection is already active. Sets the read
        timeout on the socket after the connection is established.

        Raises:
            RedisConnectionError: If the connection attempt times out.
        """
        if self.is_connected():
            return

        try:
            self._sock = socket.create_connection(
                (self._host, self._port),
                timeout=self._connect_timeout_secs
            )
            self._sock.settimeout(self._read_timeout_secs)
        except socket.timeout as e:
            raise RedisConnectionError(
                f"Timed out connecting to {self._host}:{self._port}"
            ) from e

    def close(self):
        """
        Close the TCP connection and clear the internal buffer.

        Safe to call even if the connection is already closed.
        After calling this, is_connected() will return False.
        """
        self._buffer.clear()
        self._sock.close()
        self._sock = None

    def is_connected(self) -> bool:
        """
        Check whether the socket connection is currently active.

        Note: This only checks if the socket object exists — it does
        not verify the connection is still alive on the network level.
        Use a PING to verify liveness.

        Returns:
            True if the socket is open, False otherwise.
        """
        return self._sock is not None

    def make_request(self, command_list: list[str]) -> RespValue:
        """
        Send a Redis command and return the parsed response.

        Encodes the command list into RESP2 format, sends it over the
        socket, and parses the response back into a Python value.
        Closes the connection automatically on socket errors.

        Args:
            command_list: The command and its arguments as strings.
                e.g. ['SET', 'key', 'value'] or ['HGETALL', 'user:1']

        Returns:
            The parsed response — str, int, None, or a nested list
            depending on the Redis command.

        Raises:
            TypeError: If command_list is not a list.
            ValueError: If command_list is empty.
            RedisConnectionError: If the socket is closed or a network
                error occurs during send or receive.
        """
        if not isinstance(command_list, list):
            raise TypeError(
                f'Invalid object for RESP2 encoding, '
                f'expected {type(list)} got {type(command_list)}'
            )
        if len(command_list) == 0:
            raise ValueError('Command list should not be empty')

        try:
            self._sock.sendall(self._encode(command_list))
            return self._parse_response()
        except OSError:
            self.close()
            raise RedisConnectionError("Connection Closed") from None

    def _recv_till_crlf(self) -> bytes:
        """
        Read from the socket until a CRLF (\\r\\n) sequence is found.

        Pulls data from the socket in 1024-byte chunks into the internal
        buffer until a complete line is available. Consumes the line and
        the CRLF from the buffer, leaving any remaining data intact.

        Returns:
            The line as bytes, not including the trailing CRLF.

        Raises:
            RedisConnectionError: If the server closes the connection
                before a CRLF is received.
        """
        while True:
            parts = self._buffer.split(b'\r\n', 1)
            if len(parts) == 2:
                self._buffer = parts[1]
                return bytes(parts[0])

            chunk = self._sock.recv(1024)
            if not chunk:
                self.close()
                raise RedisConnectionError("Connection Closed")
            self._buffer += chunk

    def _recv_exact(self, size: int) -> bytes:
        """
        Read exactly `size` bytes from the socket.

        Pulls data from the socket in 1024-byte chunks into the internal
        buffer until enough bytes are available, then returns exactly
        `size` bytes, leaving any remainder in the buffer.

        Args:
            size: The exact number of bytes to read. Returns empty bytes
                if size is 0 or negative.

        Returns:
            Exactly `size` bytes of data.

        Raises:
            RedisConnectionError: If the server closes the connection
                before enough bytes are received.
        """
        if size <= 0:
            return b''

        while True:
            if len(self._buffer) >= size:
                data = bytes(self._buffer[:size])
                self._buffer = self._buffer[size:]
                return data

            chunk = self._sock.recv(1024)
            if not chunk:
                self.close()
                raise RedisConnectionError("Connection Closed")
            self._buffer += chunk

    def _raise_command_error(self, error: str):
        """
        Parse a Redis error string and raise the appropriate exception.

        Args:
            error: The error string returned by Redis, e.g.
                'WRONGTYPE Operation against a key holding the wrong kind of value'
                or 'ERR syntax error'

        Raises:
            RedisWrongTypeError: If the error is a WRONGTYPE error.
            RedisCommandError: For all other Redis command errors.
        """
        if error.startswith('WRONGTYPE'):
            raise RedisWrongTypeError(error)
        else:
            raise RedisCommandError(error)

    def _parse_response(self) -> RespValue:
        """
        Parse a single RESP2 response from the buffer.

        Reads the type byte and dispatches to the appropriate parsing
        logic. For array types, recursively parses each element.

        RESP2 type bytes:
            '+' — Simple string
            '-' — Error
            ':' — Integer
            '$' — Bulk string (or null bulk string if length is -1)
            '*' — Array (or null array if length is -1)

        Returns:
            The parsed value as a Python str, int, None, or list.

        Raises:
            RedisCommandError: If Redis returns a command error response.
            RedisWrongTypeError: If Redis returns a WRONGTYPE error.
            RedisProtocolError: If an unknown RESP type byte is received.
        """
        data = self._recv_till_crlf()
        resp_type = data[0:1]

        if resp_type == b'+':
            return data[1:].decode()

        elif resp_type == b'-':
            self._raise_command_error(data[1:].decode())

        elif resp_type == b':':
            return int(data[1:].decode())

        elif resp_type == b'$':
            bulk_string_length = int(data[1:].decode())
            if bulk_string_length == -1:
                return None
            bulk_string_data = self._recv_exact(bulk_string_length + 2)
            return bulk_string_data[:-2].decode()

        elif resp_type == b'*':
            array_length = int(data[1:].decode())
            if array_length == -1:
                return None
            data = []
            for _ in range(array_length):
                data.append(self._parse_response())
            return data
        
        else:
            self.close()
            raise RedisProtocolError(
                message=(
                    f"Unknown RESP type byte received from redis server : {resp_type!r} - "
                    f"are you connected to a redis server? Got : {data[:64]!r} ..."
                ),
                raw_data=data
            )

    def _encode(self, command_list: list[str]) -> bytes:
        """
        Encode a command list into the RESP2 wire format.

        Produces an array of bulk strings as per the RESP2 spec:
            *<count>\\r\\n
            $<len>\\r\\n<data>\\r\\n
            ...

        Args:
            command_list: The command and arguments as strings.
                e.g. ['SET', 'key', 'value']

        Returns:
            The fully encoded RESP2 byte string ready to send over the socket.

        Raises:
            TypeError: If any element in command_list is not a string.
        """
        byte_parts = []

        for obj in command_list:
            if isinstance(obj, str):
                encoded = obj.encode()
                byte_parts.append(b'$' + str(len(encoded)).encode() + b'\r\n' + encoded + b'\r\n')
            else:
                raise TypeError(f'Invalid object for RESP2 encoding, expected {type(str)}, got {type(obj)}')
        
        return b'*' + str(len(byte_parts)).encode() + b'\r\n' + b''.join(byte_parts)

