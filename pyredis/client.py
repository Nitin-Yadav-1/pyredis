
from .commands import HashCommand, RedisCommand
from .connection import Connection


class Redis:
    def __init__(
            self,
            host: str = '127.0.0.1',
            port: int = 6379,
            db: int = 0,
            connect_timeout_secs: float = 5,
            read_timeout_secs: float = 10
        ):
        if not isinstance(db, int):
            raise TypeError(f"Expected {type(int)} for db, got {type(db)}")
        if db < 0 or db > 15:
            raise ValueError(f"Invalid value for db, expected b/w 0 and 15, both inclusive. Got db={db}")
        
        self._conn = Connection(
            host=host,
            port=port,
            connect_timeout_secs=connect_timeout_secs,
            read_timeout_secs=read_timeout_secs
        )
        self.redis = RedisCommand(conn=self._conn)
        self.hash = HashCommand(conn=self._conn)
        self.redis.ping()
        
        if db > 0:
            self.redis.select(db)
 
        
