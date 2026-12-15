
from email.mime import message
import socket
import threading

from protocol import send_message, receive_message

HOST = "0.0.0.0"
PORT = 5000


def handle_client(client_socket, client_address):
    print(f"Client connected: {client_address}")
    client_socket.settimeout(30)
    print("Client timeout set to 30 seconds")

    try:
        while True:
            try:
                message = receive_message(client_socket)

            except (ValueError, UnicodeDecodeError) as error:
                print(f"Invalid message from {client_address}: {error}")
                break

            if message is None:
                break
        

            print(f"Received from {client_address}: {message}")

            operation = message.get("operation")

            if operation == "LOGIN":
                response = {
                    "request_id": message.get("request_id"),
                    "status": "success",
                    "data": {"message": "Login request received"}
                }

            elif operation == "GET_PAPER":
                response = {
                    "request_id": message.get("request_id"),
                    "status": "success",
                    "data": {"paper": "Sample exam paper"}
                }

            elif operation == "HEARTBEAT":
                response = {
                    "request_id": message.get("request_id"),
                    "status": "success",
                    "data": {"message": "Server is alive"}
                }

            else:
                response = {
                    "request_id": message.get("request_id"),
                    "status": "error",
                    "data": {"message": "Unknown operation"}
                }

            send_message(client_socket, response)
    except TimeoutError:
        print(f"Client timed out: {client_address}")
    except (ConnectionError, OSError) as error:
        print(f"Connection error with {client_address}: {error}")

    except Exception as error:
        print(f"Error with {client_address}: {error}")

    finally:
        client_socket.close()
        print(f"Client disconnected: {client_address}")


def start_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server.bind((HOST, PORT))
    server.listen(100)

    print(f"TCP Server is running on {HOST}:{PORT}")

    try:
        while True:
            client_socket, client_address = server.accept()

            client_thread = threading.Thread(
                target=handle_client,
                args=(client_socket, client_address)
            )

            client_thread.start()

    except KeyboardInterrupt:
        print("\nServer stopped.")

    finally:
        server.close()


if __name__ == "__main__":
    start_server()

