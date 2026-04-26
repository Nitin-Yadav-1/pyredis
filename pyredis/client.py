from .commands import HashCommand, CoreCommand
from .connection import Connection


class Redis:
    """
    Client for interacting with a Redis server.

    Organizes commands into namespaced groups accessible as attributes:
        - client.core — core operations (GET, SET, PING, SELECT)
        - client.hash — hash operations (HSET, HGET, HDEL, HGETALL)

    On initialization, a TCP connection is established and verified with
    a PING. If a non-zero db is specified, SELECT is called automatically.

    Example:
        client = Redis(host='127.0.0.1', port=6379, db=0)
        client.core.set('key', 'value')
        client.hash.hset('user:1', key='role', value='engineer')
    """

    def __init__(
            self,
            host: str = '127.0.0.1',
            port: int = 6379,
            db: int = 0,
            connect_timeout_secs: float = 5,
            read_timeout_secs: float = 10
        ):
        """
        Initialize the Redis client and establish a connection.

        Args:
            host: Redis server hostname or IP address. Defaults to '127.0.0.1'.
            port: Redis server port. Defaults to 6379.
            db: Database index to select on connect, between 0 and 15 inclusive.
                Defaults to 0.
            connect_timeout_secs: Seconds to wait when establishing the TCP
                connection before raising a timeout error. Defaults to 5.
            read_timeout_secs: Seconds to wait for a response from Redis before
                raising a timeout error. Defaults to 10.

        Raises:
            TypeError: If db is not an integer.
            ValueError: If db is outside the range 0-15.
            ConnectionError: If the server is unreachable or PING fails.
        """
        if not isinstance(db, int):
            raise TypeError(f"Expected {type(int)} for db, got {type(db)}")
        if db < 0 or db > 15:
            raise ValueError(
                f"Invalid value for db, expected b/w 0 and 15, both inclusive. Got db={db}"
            )

        self._conn = Connection(
            host=host,
            port=port,
            connect_timeout_secs=connect_timeout_secs,
            read_timeout_secs=read_timeout_secs
        )
        self.core = CoreCommand(conn=self._conn)
        self.hash = HashCommand(conn=self._conn)
        self.core.ping()

        if db > 0:
            self.core.select(db)

    def close(self):
        self._conn.close()