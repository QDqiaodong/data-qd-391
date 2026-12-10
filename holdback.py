"""Bounded event-time holdback over persistent TCP sessions."""

import argparse
import heapq
import itertools
import json
import socketserver
import threading


class Holdback:
    def __init__(self, producers, capacity=128):
        self.watermarks = dict.fromkeys(producers, -1)
        if not self.watermarks or capacity < 1:
            raise ValueError('need registered producers and positive capacity')
        self.suspended = set()
        self.frontier = -1
        self.generation = 0
        self.capacity = capacity
        self.queue = []
        self.arrival = itertools.count()
        self.lock = threading.Lock()

    @staticmethod
    def time(message):
        time = message.get('time')
        if type(time) is not int or not 0 <= time < 2**63:
            raise ValueError('invalid event time')
        return time

    def apply(self, message):
        if not isinstance(message, dict):
            raise ValueError('expected request object')
        with self.lock:
            op = message.get('op')
            if op == 'drain':
                return self.drain()
            producer = message.get('producer')
            if not isinstance(producer, str) or producer not in self.watermarks:
                raise ValueError('unknown producer')
            if op in ('suspend', 'resume'):
                return self.change(op, producer, message)
            if producer in self.suspended:
                raise ValueError('producer suspended')
            time = self.time(message)
            if op == 'watermark':
                if time < self.watermarks[producer]:
                    raise ValueError('watermark regressed')
                self.watermarks[producer] = time
            elif op == 'offer':
                return self.offer(producer, time, message.get('value'))
            else:
                raise ValueError('unknown operation')
            return {'watermark': time}

    def change(self, op, producer, message):
        generation = message.get('generation')
        if type(generation) is not int or generation != self.generation:
            raise ValueError('stale membership generation')
        if op == 'suspend':
            if producer in self.suspended:
                raise ValueError('producer already suspended')
            self.suspended.add(producer)
        else:
            time = self.time(message)
            if producer not in self.suspended or time < max(self.frontier, self.watermarks[producer]):
                raise ValueError('resume requires a suspended producer at or beyond frontier')
            self.suspended.remove(producer)
            self.watermarks[producer] = time
        self.generation += 1
        return {'generation': self.generation}

    def offer(self, producer, time, value):
        if time <= max(self.frontier, self.watermarks[producer]):
            raise ValueError('event arrived after its watermark')
        if not isinstance(value, str) or len(value) > 128:
            raise ValueError('expected a short event value')
        if len(self.queue) >= self.capacity:
            raise ValueError('holdback queue full')
        heapq.heappush(self.queue, (time, next(self.arrival), producer, value))
        return {'queued': len(self.queue)}

    def drain(self):
        active = [time for producer, time in self.watermarks.items() if producer not in self.suspended]
        if active:
            self.frontier = max(self.frontier, min(active))
        events = []
        while self.queue and self.queue[0][0] <= self.frontier:
            time, _, producer, value = heapq.heappop(self.queue)
            events.append({'time': time, 'producer': producer, 'value': value})
        return {'frontier': self.frontier, 'events': events}


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(2049):
            if len(line) > 2048 or not line.endswith(b'\n'):
                self.reply({'error': 'invalid frame size'})
                return
            try:
                result = self.server.buffer.apply(json.loads(line))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, port, buffer):
        self.buffer = buffer
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('producers', nargs='+')
    args = parser.parse_args()
    with Server(args.port, Holdback(args.producers)) as server:
        server.serve_forever()
