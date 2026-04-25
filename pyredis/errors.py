

class RedisError(Exception):
    '''Base error for all redis errors'''
    pass


class RedisConnectionError(RedisError):
    '''Error raised when redis server can't be connected'''
    pass


class RedisProtocolError(RedisError):
    '''Redis server responded with something that violates the RESP protocol'''
    def __init__(self, message: str, raw_data: bytes = b""):
        self.raw_data = raw_data
        super().__init__(message)


class RedisCommandError(RedisError):
    '''Base error for responses where redis server returns RESP2 error string'''
    pass

class RedisWrongTypeError(RedisCommandError):
    '''Operation on wrong type of key'''
    pass