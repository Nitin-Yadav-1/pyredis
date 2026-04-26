# pyredis

A Redis client built from scratch in Python — raw TCP sockets, RESP2 protocol, no third-party dependencies.

Built as a practice project to understand how Redis clients work under the hood: 
how commands are encoded, sent over a socket, and how responses are parsed back into Python values.

---

## Features

- RESP2 protocol implementation (encoding and parsing)
- Namespaced command groups (`core`, `hash`)
- Type-validated responses with descriptive errors

---

## Installation

```bash
git clone https://github.com/yourname/pyredis.git
cd pyredis
pip install -e .
```

---

## Quick Start

```python
from pyredis import Redis

client = Redis(host='127.0.0.1', port=6379, db=0)

# core commands
client.core.set('name', 'key')
client.core.get('name')  # → 'key'

# hash commands
client.hash.hset('user:1', key='role', value='engineer')
client.hash.hget('user:1', 'role')  # → 'engineer'

client.close()
```

---

## Connecting to Redis

```python
from pyredis import Redis

client = Redis(
    host='127.0.0.1',
    port=6379,
    db=0,
    connect_timeout_secs=5,
    read_timeout_secs=10
)
```

| Parameter | Type | Default | Description |
|---|---|---|---|
| `host` | `str` | `'127.0.0.1'` | Redis server hostname or IP |
| `port` | `int` | `6379` | Redis server port |
| `db` | `int` | `0` | Database index (0–15) |
| `connect_timeout_secs` | `float` | `5` | Timeout when establishing the TCP connection |
| `read_timeout_secs` | `float` | `10` | Timeout when waiting for a response |
---

## Command Reference

### Core — `client.core`

| Method | Redis Command | Returns |
|---|---|---|
| `ping(value=None)` | `PING` | `str` |
| `select(db)` | `SELECT` | `bool` |
| `set(key, value)` | `SET` | `bool` |
| `get(key)` | `GET` | `str \| None` |

```python
client.core.ping()                # → 'PONG'
client.core.ping('hello')         # → 'hello'
client.core.set('key', 'value')   # → True
client.core.get('key')            # → 'value'
client.core.get('missing')        # → None
client.core.select(1)             # → True
```

### Hash — `client.hash`

| Method | Redis Command | Returns |
|---|---|---|
| `hset(name, key, value)` | `HSET` | `int` |
| `hset(name, mapping={...})` | `HSET` | `int` |
| `hget(name, key)` | `HGET` | `str \| None` |
| `hdel(name, *keys)` | `HDEL` | `int` |
| `hgetall(name)` | `HGETALL` | `dict` |

```python
# single field
client.hash.hset('user:1', key='name', value='lorem ipsum')  # → 1

# multiple fields via mapping
client.hash.hset('user:1', mapping={'type': 'admin', 'city': 'dolores sit'})  # → 2

client.hash.hget('user:1', 'name')     # → 'lorem ipsum'
client.hash.hget('user:1', 'missing')  # → None
client.hash.hget('user:1', 'type')  # → 'admin'

client.hash.hdel('user:1', 'city')     # → 1

client.hash.hgetall('user:1')
# → {'name': 'lorem ipsum', 'type': 'admin'}
```

---

## Project Structure

```
pyredis/
├── __init__.py      # public API surface
├── client.py        # Redis client — connection setup and command namespaces
├── commands.py      # CoreCommand, HashCommand
├── connection.py    # TCP socket, RESP2 encode/decode
└── errors.py        # Exception hierarchy
```

---

## Limitations

- **No connection pooling** — one connection per client instance. Not safe for multithreaded use.
- **RESP2 only** — does not support RESP3 (Redis 6+).
- **No SSL/TLS** support.
- **Limited command coverage** — only core string and hash commands are implemented.

---
