"""Sends GET /app.js to 127.0.0.1:PORT N times on one connection, one at a time, and prints the mean round trip.

The client of bench/http_cpu.sh: the same for both servers. Usage: http_client.py PORT N
"""

import socket
import sys
import time

port, count = int(sys.argv[1]), int(sys.argv[2])
connection = socket.create_connection(("127.0.0.1", port))
connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
request = b"GET /app.js HTTP/1.1\r\nhost: localhost\r\n\r\n"
start = time.perf_counter()
for _ in range(count):
    connection.sendall(request)
    response = b""
    while True:
        response += connection.recv(65536)
        head, separator, body = response.partition(b"\r\n\r\n")
        if separator and len(body) >= 1024:
            break
print(f"{(time.perf_counter() - start) / count * 1e6:.1f}")
