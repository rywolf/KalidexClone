#!/usr/bin/env python3
"""Prismix Live OSC bridge.

Browsers cannot open UDP sockets, so this relays OSC between your controllers
and the Prismix Live page:

  controller --UDP OSC--> this bridge --WebSocket--> Prismix Live
  controller <--UDP OSC-- this bridge <--WebSocket-- Prismix Live (feedback)
  Resolume Arena <--UDP OSC-- this bridge <--WebSocket-- Prismix Live (Resolume link)

Messages the page sends with the /@arena prefix go to Resolume Arena's OSC input
(Preferences > OSC > OSC Input, port 7000) with the prefix removed. Arena ignores
OSC sent to 127.0.0.1, so by default they go to this computer's network address.

Standard library only (Python 3.8+). Usage:

  python osc-bridge.py                       # OSC in on UDP 8000, page on ws://localhost:8090
  python osc-bridge.py --in 8000 --out 192.168.1.50:9000 --arena 192.168.1.20:7000

Then open Prismix Live, click the OSC tab and press Connect.
"""
import argparse
import asyncio
import base64
import hashlib
import socket
import struct

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_FRAME = 65536

clients = set()
send_sock = None    # separate UDP socket for feedback (keeps send errors off the receive socket)
out_addr = None     # (host, port) for feedback, or None
allow_any_origin = False
arena_addr = None   # (host, port) of Resolume Arena's OSC input, or None
ARENA_PREFIX = b"/@arena/"
stats = {"in": 0, "out": 0, "arena": 0}


def origin_ok(origin):
    if allow_any_origin or origin is None:
        return True
    o = origin.decode("latin-1").lower()
    if o == "null":  # page opened from a file
        return True
    for host in ("localhost", "127.0.0.1", "[::1]"):
        for scheme in ("http://", "https://"):
            if o == scheme + host or o.startswith(scheme + host + ":"):
                return True
    return False


def send_frame(writer, payload, opcode=0x2):
    n = len(payload)
    if n < 126:
        header = bytes([0x80 | opcode, n])
    elif n < 65536:
        header = bytes([0x80 | opcode, 126]) + struct.pack(">H", n)
    else:
        header = bytes([0x80 | opcode, 127]) + struct.pack(">Q", n)
    writer.write(header + payload)


async def ws_client(reader, writer):
    peer = writer.get_extra_info("peername")
    data = b""
    try:
        while b"\r\n\r\n" not in data:
            chunk = await reader.read(2048)
            if not chunk or len(data) > 16384:
                writer.close()
                return
            data += chunk
    except ConnectionError:
        return
    headers = {}
    for line in data.split(b"\r\n")[1:]:
        if b":" in line:
            k, v = line.split(b":", 1)
            headers[k.strip().lower()] = v.strip()
    key = headers.get(b"sec-websocket-key")
    if not key or headers.get(b"upgrade", b"").lower() != b"websocket":
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()
        return
    if not origin_ok(headers.get(b"origin")):
        print(f"[ws] refused connection from origin {headers.get(b'origin')!r} (use --allow-any-origin to permit)")
        writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()
        return
    accept = base64.b64encode(hashlib.sha1(key + GUID).digest())
    writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                 b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n")
    await writer.drain()
    clients.add(writer)
    print(f"[ws] page connected ({peer[0]}:{peer[1]}) - {len(clients)} client(s)")
    try:
        while True:
            h = await reader.readexactly(2)
            opcode, masked, length = h[0] & 0x0F, h[1] & 0x80, h[1] & 0x7F
            if length == 126:
                length = struct.unpack(">H", await reader.readexactly(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", await reader.readexactly(8))[0]
            if length > MAX_FRAME:
                break
            mask = await reader.readexactly(4) if masked else b"\0\0\0\0"
            payload = bytearray(await reader.readexactly(length))
            for i in range(length):
                payload[i] ^= mask[i & 3]
            if opcode == 0x8:      # close
                send_frame(writer, b"", 0x8)
                break
            if opcode == 0x9:      # ping
                send_frame(writer, bytes(payload), 0xA)
            elif opcode in (0x1, 0x2) and payload.startswith(ARENA_PREFIX):
                if arena_addr and send_sock:
                    end = payload.find(b"\0")
                    if end > 0:
                        addr = bytes(payload[7:end])                  # keep the leading "/"
                        rest = bytes(payload[(end // 4 + 1) * 4:])    # type tags + arguments
                        try:
                            send_sock.sendto(addr + b"\0" * (4 - len(addr) % 4) + rest, arena_addr)
                            stats["arena"] += 1
                        except OSError:
                            pass
            elif opcode in (0x1, 0x2) and out_addr and send_sock:
                try:
                    send_sock.sendto(bytes(payload), out_addr)
                    stats["out"] += 1
                except OSError:
                    pass  # nobody listening for feedback; that's fine
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        clients.discard(writer)
        writer.close()
        print(f"[ws] page disconnected - {len(clients)} client(s)")


def quiet_udp_socket():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # Windows: stop ICMP "port unreachable" replies from surfacing as connection
    # resets, which would otherwise make the socket stop receiving.
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        s.ioctl(socket.SIO_UDP_CONNRESET, False)
    return s


class OscIn(asyncio.DatagramProtocol):
    def error_received(self, exc):
        pass

    def datagram_received(self, data, addr):
        stats["in"] += 1
        for w in list(clients):
            try:
                send_frame(w, data)
            except Exception:
                clients.discard(w)


def local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


async def report():
    last = dict(stats)
    while True:
        await asyncio.sleep(10)
        if stats != last:
            print(f"[osc] {stats['in'] - last['in']} in, {stats['out'] - last['out']} out, {stats['arena'] - last['arena']} to Arena (last 10 s)")
            last = dict(stats)


async def main():
    global send_sock, out_addr, arena_addr, allow_any_origin
    ap = argparse.ArgumentParser(description="Relay OSC (UDP) to Prismix Live (WebSocket).")
    ap.add_argument("--in", dest="inport", type=int, default=8000, help="UDP port to receive OSC on (default 8000)")
    ap.add_argument("--bind", default="0.0.0.0", help="address to receive OSC on (default all interfaces)")
    ap.add_argument("--ws", type=int, default=8090, help="WebSocket port for the page (default 8090)")
    ap.add_argument("--out", default="127.0.0.1:9000", help="host:port to send feedback OSC to, or 'none' (default 127.0.0.1:9000)")
    ap.add_argument("--arena", default="auto", help="host:port of Resolume Arena's OSC input, 'auto' (this computer's network address, port 7000) or 'none'")
    ap.add_argument("--allow-any-origin", action="store_true", help="let pages from any website connect (default: localhost and local files only)")
    a = ap.parse_args()
    allow_any_origin = a.allow_any_origin
    if a.out.lower() != "none":
        host, _, port = a.out.rpartition(":")
        out_addr = (host or "127.0.0.1", int(port))
    if a.arena.lower() == "auto":
        arena_addr = (local_ip(), 7000)
    elif a.arena.lower() != "none":
        host, _, port = a.arena.rpartition(":")
        arena_addr = (host or local_ip(), int(port))
    loop = asyncio.get_running_loop()
    rsock = quiet_udp_socket()
    try:
        rsock.bind((a.bind, a.inport))
    except OSError as e:
        raise SystemExit(f"Could not listen on UDP port {a.inport}: {e}. Is another OSC app using it? Try --in <port>.")
    await loop.create_datagram_endpoint(OscIn, sock=rsock)
    send_sock = quiet_udp_socket()
    send_sock.setblocking(False)
    server = await asyncio.start_server(ws_client, "127.0.0.1", a.ws)
    print("Prismix Live OSC bridge")
    print(f"  OSC in    : udp://{local_ip()}:{a.inport}  (point your controller here)")
    print(f"  Page      : ws://localhost:{a.ws}  (OSC tab -> Connect)")
    print(f"  Feedback  : {'udp://%s:%d' % out_addr if out_addr else 'off'}")
    print(f"  Arena     : {'udp://%s:%d' % arena_addr if arena_addr else 'off'}  (Resolume link)")
    print("  Ctrl+C to stop.")
    asyncio.create_task(report())
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
