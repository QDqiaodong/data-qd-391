import json
import socket
from contextlib import contextmanager
from threading import Thread

from holdback import Holdback, Server


@contextmanager
def connected():
    with Server(0, Holdback(('east', 'west'), capacity=4)) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            with socket.create_connection(server.server_address, timeout=3) as conn, conn.makefile('rwb') as io:
                def send(op, **payload):
                    io.write(json.dumps({'op': op, **payload}).encode() + b'\n')
                    io.flush()
                    return json.loads(io.readline())
                yield send
        finally:
            server.shutdown()
            thread.join()


def scenario(send):
    assert send('offer', producer='west', time=8, value='W')['queued'] == 1
    assert send('offer', producer='east', time=5, value='E')['queued'] == 2
    assert send('watermark', producer='east', time=10) == {'watermark': 10}
    assert send('drain') == {'events': [], 'frontier': -1}
    assert send('suspend', producer='west', generation=0) == {'generation': 1}
    result = send('drain')
    assert result['frontier'] == 10 and [event['value'] for event in result['events']] == ['E', 'W']
    assert 'error' in send('resume', producer='west', generation=1, time=9)
    assert send('resume', producer='west', generation=1, time=10) == {'generation': 2}
    assert 'error' in send('offer', producer='west', time=10, value='late')
    assert send('offer', producer='west', time=12, value='next') == {'queued': 1}
    print('Same connection: blocked frontier -1, released [E, W] at 10, late event rejected, time 12 queued')


if __name__ == '__main__':
    with connected() as send:
        scenario(send)
