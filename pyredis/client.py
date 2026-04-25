
from .commands import HashCommand, StringCommand, ListCommand
from .connection import Connection


class Redis:
    def __init__(self):
        self.conn = Connection()
        self.str = StringCommand(conn=self.conn)
        self.hash = HashCommand(conn=self.conn)
 
        
