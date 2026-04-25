
import socket


class Connection:
    def __init__(self, host: str = 'localhost', port: int = 6379):
        self._host = host
        self._port = port
        self._sock = socket.socket(family=socket.AF_INET, type=socket.SOCK_STREAM)
        self._sock.connect((self._host, self._port))
        self._buffer: bytearray = bytearray()

    def _recv_till_crlf(self) -> bytes:
        while True:
            parts = self._buffer.split(b'\r\n', 1)
            if len(parts) == 2:
                self._buffer = parts[1]
                return bytes(parts[0])
        
            chunk = self._sock.recv(1024)
            if not chunk:
                raise ValueError("Connection closed")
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
                raise ValueError("Connection closed")
            self._buffer += chunk

    def make_request(self, command_list: list[str | bytes]):
        self._sock.sendall(self._encode(command_list))
        return self._parse_response()
    
    def _parse_response(self) -> str | int | list | None:
        data = self._recv_till_crlf()
        if not data:
            raise ValueError("RESP protocol error from redis server. Check if connection settings actually points to a redis server")
        
        resp_type = data[0:1]

        if resp_type == b'+':
            return data[1:].decode()
        
        elif resp_type == b'-':
            return data[1:].decode()
        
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
            raise ValueError(f"Invalid response type from redis server : {resp_type}")
    
    def _encode(self, command_list: list[str | bytes]) -> bytes:
        byte_parts = []

        for obj in command_list:
            if isinstance(obj, str):
                encoded = obj.encode()
                byte_parts.append(b'$' + str(len(encoded)).encode() + b'\r\n' + encoded + b'\r\n')
            elif isinstance(obj, bytes):
                byte_parts.append(b'$' + str(len(obj)).encode() + b'\r\n' + obj + b'\r\n')
            else:
                raise ValueError('Invalid object for RESP2 encoding')
        
        return b'*' + str(len(byte_parts)).encode() + b'\r\n' + b''.join(byte_parts)

