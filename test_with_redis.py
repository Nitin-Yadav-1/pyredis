from redisclient.client import Redis

client = Redis()

print('set : ', client.str.set('key', 'value'))
print('get : ', client.str.get('key'))

print('setcount : ', client.hash.hset('key', 'key1', 'val1'))
print('setcount : ', client.hash.hset('testhash', 'key2', 'val2'))

print(client.hash.hget('testhash', 'key1'))
print(client.hash.hget('testhash', 'key2'))
print(client.hash.hget('aflkj', 'lorem'))

print(client.hash.hgetall('testhash'))

print('delcount : ', client.hash.hdel('testhash', 'key1'))
print('delcount : ', client.hash.hdel('testhash', 'key2'))
print('delcount : ', client.hash.hdel('testhash', 'lorem'))
