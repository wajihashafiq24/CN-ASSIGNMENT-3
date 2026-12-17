"""Asyncio version of the framing layer.

Wire format is identical to protocol.py (Member 1):
    4-byte big-endian length  +  UTF-8 JSON payload
so the threaded client/tests and the async server speak the same protocol.

Timeouts are built in because a slow client ("slowloris") must not be able
to hold a connection open by dripping bytes:
    idle_timeout : how long we wait for the FIRST byte of a new message
    read_timeout : once a message has started, how long the rest may take
"""
import asyncio
import json
import struct

from server.protocol import HEADER_SIZE, MAX_MESSAGE_SIZE

MAX_REQUEST_SIZE = 64 * 1024  # requests are small (an answer); 64 KB is plenty


async def read_message(reader, idle_timeout, read_timeout, max_size=MAX_REQUEST_SIZE):
    """Return a decoded dict, or None if the peer closed cleanly between messages.

    Raises asyncio.TimeoutError, ConnectionError or ValueError.
    """
    try:
        first = await asyncio.wait_for(reader.readexactly(1), idle_timeout)
    except asyncio.IncompleteReadError:
        return None  # clean EOF at a message boundary

    try:
        rest = await asyncio.wait_for(reader.readexactly(HEADER_SIZE - 1), read_timeout)
        length = struct.unpack("!I", first + rest)[0]
        if length == 0 or length > max_size:
            raise ValueError(f"Invalid message length: {length}")
        payload = await asyncio.wait_for(reader.readexactly(length), read_timeout)
    except asyncio.IncompleteReadError:
        raise ConnectionError("Connection closed in the middle of a message")

    return json.loads(payload.decode("utf-8"))  # JSONDecodeError/UnicodeDecodeError are ValueErrors


async def write_message(writer, message, write_timeout):
    payload = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(payload) > MAX_MESSAGE_SIZE:
        raise ValueError("Message is too large")
    # header + payload in ONE write -> one TCP segment for small messages
    writer.write(struct.pack("!I", len(payload)) + payload)
    await asyncio.wait_for(writer.drain(), write_timeout)
