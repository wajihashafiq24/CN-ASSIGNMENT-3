
import socket
import threading

from protocol import send_message, receive_message

HOST = "127.0.0.1"
PORT = 5000


def test_client(client_number):
    try:
        client = socket.create_connection((HOST, PORT))

        message = {
            "request_id": str(client_number),
            "operation": "LOGIN"
        }

        send_message(client, message)

        response = receive_message(client)

        print(f"Client {client_number} received: {response}")

        client.close()

    except Exception as error:
        print(f"Client {client_number} error: {error}")


threads = []

for i in range(1, 6):
    thread = threading.Thread(target=test_client, args=(i,))
    threads.append(thread)
    thread.start()

for thread in threads:
    thread.join()

print("All clients tested.")
