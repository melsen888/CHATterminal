import socket
import threading

# Konfigurasi server
HOST = "127.0.0.1"  # localhost
PORT = 9999        # bebas asal sama di client

# Buat socket TCP
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind((HOST, PORT))
server.listen()

clients = []
usernames = []

def broadcast(message, client_socket):
    """Kirim pesan ke semua client"""
    for client in clients:
        if client != client_socket:
            try:
                client.send(message)
            except:
                clients.remove(client)

def handle_client(client):
    """Terima & handle pesan dari client"""
    while True:
        try:
            message = client.recv(1024)
            broadcast(message, client)
        except:
            index = clients.index(client)
            clients.remove(client)
            username = usernames[index]
            broadcast(f"{username} keluar dari chat.".encode("utf-8"), client)
            usernames.remove(username)
            client.close()
            break

def receive():
    """Terima koneksi client baru"""
    print("Server berjalan dan menunggu koneksi...")
    while True:
        client, address = server.accept()
        print(f"Terhubung dengan {address}")

        client.send("USERNAME".encode("utf-8"))
        username = client.recv(1024).decode("utf-8")
        usernames.append(username)
        clients.append(client)

        print(f"Username {username} terhubung")
        broadcast(f"{username} bergabung ke chat.".encode("utf-8"), client)
        client.send("Terhubung ke server!".encode("utf-8"))

        thread = threading.Thread(target=handle_client, args=(client,))
        thread.start()

receive()
