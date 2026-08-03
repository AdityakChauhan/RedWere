#!/usr/bin/env python3
import concurrent.futures
import random
import socket
import sys
import time

host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
port = int(sys.argv[2]) if len(sys.argv) > 2 else 6379

def command(*args):
    payload = f"*{len(args)}\r\n".encode()
    for arg in args:
        value = str(arg).encode()
        payload += f"${len(value)}\r\n".encode() + value + b"\r\n"
    return payload

def client(index):
    end = time.time() + 30
    with socket.create_connection((host, port)) as sock:
        while time.time() < end:
            key = f"stress:{random.randrange(1000)}"
            payload = random.choice([command("SET", key, index), command("GET", key), command("INCR", key)])
            sock.sendall(payload)
            sock.recv(4096)

with concurrent.futures.ThreadPoolExecutor(max_workers=100) as pool:
    list(pool.map(client, range(100)))
print("stress test completed")
