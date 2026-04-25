import socket
from typing import Union


from .errors import (
    RedisConnectionError, 
    RedisProtocolError, 
    RedisCommandError, 
    RedisWrongTypeError
)


RespValue = Union[str, int, None, list["RespValue"]]


class Connection:
    def __init__(
        self,
        host: str,
        port: int,
        connect_timeout_secs: float,
        read_timeout_secs: float,
    ):
        self._host = host
        self._port = port
        self._connect_timeout_secs: float = connect_timeout_secs
        self._read_timeout_secs: float = read_timeout_secs
        self._buffer: bytearray = bytearray()
        self._sock: socket.socket | None = None
        self.connect()

    def connect(self):
        if self.is_connected():
            return
        
        try:
            self._sock = socket.create_connection(
                (self._host, self._port),
                timeout=self._connect_timeout_secs
            )
            self._sock.settimeout(self._read_timeout_secs)
        except socket.timeout as e:
            raise RedisConnectionError(f"Timed out connecting to {self._host}:{self._port}") from e

    def close(self):
        self._buffer.clear()
        self._sock.close()
        self._sock = None

    def is_connected(self) -> bool:
        return self._sock is not None
    
    def make_request(self, command_list: list[str]) -> RespValue:
        if not isinstance(command_list, list):
            raise TypeError(f'Invalid object for RESP2 encoding, expected {type(list)} got {type(command_list)}')
        if len(command_list) == 0:
            raise ValueError(f'Command list should not be empty')
        
        try:
            self._sock.sendall(self._encode(command_list))
            return self._parse_response()
        except OSError:
            self.close()
            raise RedisConnectionError("Connection Closed") from None
    
    def _recv_till_crlf(self) -> bytes:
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
        if size <= 0:
            return b''
        
        while True:
            if len(self._buffer) == size:
                data = bytes(self._buffer)
                self._buffer.clear()
                return data
            elif len(self._buffer) > size:
                data = bytes(self._buffer[:size])
                self._buffer = self._buffer[size:]
                return data
            
            chunk = self._sock.recv(1024)
            if not chunk:
                self.close()
                raise RedisConnectionError("Connection Closed")
            self._buffer += chunk

    def _raise_command_error(self, error: str):
        if error.startswith('WRONGTYPE'):
            raise RedisWrongTypeError(error)
        else:
            raise RedisCommandError(error)

    def _parse_response(self) -> RespValue:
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
            bulk_string_length += 2
            bulk_string_data = self._recv_exact(bulk_string_length)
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
        byte_parts = []

        for obj in command_list:
            if isinstance(obj, str):
                encoded = obj.encode()
                byte_parts.append(b'$' + str(len(encoded)).encode() + b'\r\n' + encoded + b'\r\n')
            else:
                raise TypeError(f'Invalid object for RESP2 encoding, expected {type(str)}, got {type(obj)}')
        
        return b'*' + str(len(byte_parts)).encode() + b'\r\n' + b''.join(byte_parts)

