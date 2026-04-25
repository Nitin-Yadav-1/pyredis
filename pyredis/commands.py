
from abc import ABC
from .connection import Connection
from .errors import RedisProtocolError


class Command(ABC):
    def __init__(self, conn: Connection):
        self._conn = conn

    def execute_command(self, cmd_list: list[str], expected_return_types: tuple):
        response = self._conn.make_request(cmd_list)
        if not isinstance(response, expected_return_types):
            raise RedisProtocolError(
                message=(
                    f"Unexpected response type for command '{cmd_list[0]}': "
                    f"expected {expected_return_types}, got {type(response)}"
                )
            )
        return response


class RedisCommand(Command):
    def ping(self, value: str | None = None) -> str:
        parts = ['PING']
        if value:
            parts.append(value)
        return self.execute_command(parts, (str,))

    def select(self, db: int) -> bool:
        if not isinstance(db, int):
            raise TypeError(f"Expected {type(int)} for db, got {type(db)}")
        if db < 0 or db > 15:
            raise ValueError(f"Invalid value for db, expected b/w 0 and 15, both inclusive. Got db={db}")
        parts = ['SELECT', str(db)]
        response = self.execute_command(parts, (str,))
        return response == 'OK'

    def set(self, key: str, value: str) -> bool:
        parts = ['SET', key, value]
        response = self.execute_command(parts, (str,))
        return response == 'OK'
    
    def get(self, key: str) -> str | None:
        parts = ['GET', key]
        return self.execute_command(parts, (str, type(None)))


class HashCommand(Command):
    def hset(self, hash: str, key: str, value: str) -> int:
        parts = ['HSET', hash, key, value]
        return self.execute_command(parts, (int,))

    def hget(self, hash: str, key: str) -> str | None:
        parts = ['HGET', hash, key]
        return self.execute_command(parts, (str, type(None)))
    
    def hdel(self, hash: str, key: str) -> int:
        parts = ['HDEL', hash, key]
        return self.execute_command(parts, (int,))

    def hgetall(self, hash: str) -> dict:
        parts = ['HGETALL', hash]
        response = self.execute_command(parts, (list,))
        return {response[i] : response[i+1] for i in range(0, len(response), 2)}
        
