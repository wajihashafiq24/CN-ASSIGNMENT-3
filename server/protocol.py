
import json
import struct
import socket

HEADER_SIZE = 4
MAX_MESSAGE_SIZE = 1024 * 1024


def recv_exact(sock, size):
    data = b""

    while len(data) < size:
        chunk = sock.recv(size - len(data))

        if not chunk:
            if len(data) == 0:
                return None

            raise ConnectionError("Connection closed unexpectedly")

        data += chunk

    return data


def send_message(sock, message):
    payload = json.dumps(message).encode("utf-8")

    if len(payload) > MAX_MESSAGE_SIZE:
        raise ValueError("Message is too large")

    header = struct.pack("!I", len(payload))

    sock.sendall(header + payload)


def receive_message(sock):
    header = recv_exact(sock, HEADER_SIZE)

    if header is None:
        return None

    message_length = struct.unpack("!I", header)[0]

    if message_length == 0 or message_length > MAX_MESSAGE_SIZE:
        raise ValueError("Invalid message length")

    payload = recv_exact(sock, message_length)

    if payload is None:
        raise ConnectionError("Message body is incomplete")

    return json.loads(payload.decode("utf-8"))
