
from abc import ABC
from .connection import Connection


class Command(ABC):
    def __init__(self, conn: Connection):
        self._conn = conn

    def execute_command(self, cmd_list: list[str | bytes], expected_return_types: tuple):
        response = self._conn.make_request(cmd_list)
        if not isinstance(response, expected_return_types):
            raise ValueError(response)
        return response
    

class StringCommand(Command):
    def set(self, key: str, value: str) -> bool:
        parts = ['SET', key, value]
        response = self.execute_command(parts, (str,))
        return response == 'OK'
    
    def get(self, key: str) -> str:
        parts = ['GET', key]
        return self.execute_command(parts, (str,))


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
        

class ListCommand(Command):
    def lpush(self, list: str, value: str):
        pass