from .connection import ConnectionPool
from .errors import RedisProtocolError


class Command:
    """
    Base class for Redis command groups.

    Holds a shared connection instance and provides a common
    method for sending commands and validating response types.
    """

    def __init__(self, conn_pool: ConnectionPool):
        """
        Args:
            conn: An active Connection instance used to communicate with Redis.
        """
        self._conn_pool: ConnectionPool = conn_pool

    def execute_command(self, cmd_list: list[str], expected_return_types: tuple):
        """
        Send a command to Redis and validate the response type.

        Args:
            cmd_list: The command and its arguments as a list of strings.
                e.g. ['SET', 'key', 'value']
            expected_return_types: A tuple of acceptable Python types for the response.
                e.g. (str,) or (str, type(None))

        Returns:
            The raw response from Redis if it matches the expected type.

        Raises:
            RedisProtocolError: If the response type does not match expected_return_types.
        """
        with self._conn_pool.connection() as conn:
            response = conn.make_request(cmd_list)
            if not isinstance(response, expected_return_types):
                raise RedisProtocolError(
                    message=(
                        f"Unexpected response type for command '{cmd_list[0]}': "
                        f"expected {expected_return_types}, got {type(response)}"
                    )
                )
            return response


class CoreCommand(Command):
    """
    Commands for core Redis operations: strings, server utilities.
    """

    def ping(self, value: str | None = None) -> str:
        """
        Ping the Redis server to check connectivity.

        Args:
            value: Optional message to echo back. If omitted, Redis returns 'PONG'.

        Returns:
            'PONG' if no value is provided, otherwise the echoed value.
        """
        parts = ['PING']
        if value:
            parts.append(value)
        return self.execute_command(parts, (str,))

    def select(self, db: int) -> bool:
        """
        Switch to a different Redis database.

        Args:
            db: Database index, must be between 0 and 15 inclusive.

        Returns:
            True if the database was selected successfully.

        Raises:
            TypeError: If db is not an integer.
            ValueError: If db is outside the valid range.
        """
        if not isinstance(db, int):
            raise TypeError(f"Expected {type(int)} for db, got {type(db)}")
        if db < 0 or db > 15:
            raise ValueError(
                f"Invalid value for db, expected b/w 0 and 15, both inclusive. Got db={db}"
            )
        parts = ['SELECT', str(db)]
        response = self.execute_command(parts, (str,))
        return response == 'OK'

    def set(self, key: str, value: str) -> bool:
        """
        Set a string value for a key.

        Args:
            key: The key to set.
            value: The string value to store.

        Returns:
            True if the value was set successfully.
        """
        parts = ['SET', key, value]
        response = self.execute_command(parts, (str,))
        return response == 'OK'

    def get(self, key: str) -> str | None:
        """
        Get the value of a key.

        Args:
            key: The key to retrieve.

        Returns:
            The string value if the key exists, None otherwise.
        """
        parts = ['GET', key]
        return self.execute_command(parts, (str, type(None)))


class HashCommand(Command):
    """
    Commands for Redis hash operations (HSET, HGET, HDEL, HGETALL).
    """

    def hset(
            self,
            name: str,
            key: str | None = None,
            value: str | None = None,
            mapping: dict[str, str] | None = None
        ) -> int:
        """
        Set one or more fields in a hash.

        Either a key-value pair or a mapping must be provided, or both.

        Args:
            name: The hash key name.
            key: Field name to set. Must be paired with value.
            value: Field value to set. Must be paired with key.
            mapping: A dictionary of field-value pairs to set in bulk.

        Returns:
            The number of new fields that were added (existing fields updated
            do not count).

        Raises:
            ValueError: If only one of key/value is provided, or if neither
                key-value pair nor mapping is given.
        """
        if (key is None) != (value is None):
            raise ValueError("key and value must both be provided together")
        if key is None and not mapping:
            raise ValueError("Either key-value pair or mapping is required")

        parts = ['HSET', name]
        if key:
            parts.extend((key, value))
        if mapping:
            for item in mapping.items():
                parts.extend(item)
        return self.execute_command(parts, (int,))

    def hget(self, name: str, key: str) -> str | None:
        """
        Get the value of a field in a hash.

        Args:
            name: The hash key name.
            key: The field name to retrieve.

        Returns:
            The field value if it exists, None otherwise.
        """
        parts = ['HGET', name, key]
        return self.execute_command(parts, (str, type(None)))

    def hdel(self, name: str, *keys: str) -> int:
        """
        Delete one or more fields from a hash.

        Args:
            name: The hash key name.
            *keys: One or more field names to delete.

        Returns:
            The number of fields that were removed.

        Raises:
            ValueError: If no keys are provided.
        """
        if not keys:
            raise ValueError('At least one key is required')
        parts = ['HDEL', name, *keys]
        return self.execute_command(parts, (int,))

    def hgetall(self, name: str) -> dict:
        """
        Get all fields and values in a hash.

        Args:
            name: The hash key name.

        Returns:
            A dictionary mapping field names to their values.
            Returns an empty dict if the hash does not exist.
        """
        parts = ['HGETALL', name]
        response = self.execute_command(parts, (list,))
        return {response[i]: response[i + 1] for i in range(0, len(response), 2)}