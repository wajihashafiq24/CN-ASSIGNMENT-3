
import socket

HOST = "127.0.0.1"
PORT = 5000

client = socket.create_connection((HOST, PORT))

print("Client connected to server.")

client.close()

print("Client disconnected without sending data.")
