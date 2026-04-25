
from .commands import HashCommand, RedisCommand
from .connection import Connection


class Redis:
    def __init__(self):
        self.conn = Connection()
        self.redis = RedisCommand(conn=self.conn)
        self.hash = HashCommand(conn=self.conn)
        self.redis.ping()
 
        
