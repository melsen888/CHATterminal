#!/usr/bin/env python3
"""
callcenter.py
Prototipe: Terminal chat + Walkie-talkie (UDP audio) + Live speech-to-text (save .txt)
Usage:
    Server:
        python callcenter.py server --tcp-port 5001 --udp-port 6001
    Client:
        python callcenter.py client --server-ip 192.168.1.2 --tcp-port 5001 --udp-port 6001
"""

import argparse
import socket
import threading
import time
import sys
import os
from datetime import datetime

# Speech recognition
import speech_recognition as sr

# Audio
import pyaudio

# --------------------
# Config audio params
# --------------------
CHUNK = 1024
FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000  # 16000 is good for speech recognition
MAX_RECORD_SECONDS = 8  # push-to-talk limit

# --------------------
# Helper functions
# --------------------
def timestamp():
    return datetime.now().strftime("%Y-%m-%d_%H-%M-%S")

# --------------------
# Server implementation
# --------------------
class Server:
    def __init__(self, tcp_port=5001, udp_port=6001):
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.tcp_sock = None
        self.clients = {}  # socket -> (name, addr)
        self.clients_lock = threading.Lock()
        self.udp_clients = set()  # set of (ip, udp_port) to broadcast audio
        self.log_file = "server_logs.txt"
        open(self.log_file, "a").close()

    def start(self):
        print("[SERVER] Starting server...")
        # Start TCP listener
        self.tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_sock.bind(("0.0.0.0", self.tcp_port))
        self.tcp_sock.listen(10)
        threading.Thread(target=self.tcp_accept_loop, daemon=True).start()

        # Start UDP receiver for audio and re-broadcaster
        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.bind(("0.0.0.0", self.udp_port))
        threading.Thread(target=self.udp_loop, args=(udp_sock,), daemon=True).start()

        print(f"[SERVER] TCP port {self.tcp_port} and UDP port {self.udp_port} running.")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[SERVER] Shutdown requested. Exiting...")
            self.tcp_sock.close()

    def tcp_accept_loop(self):
        print("[SERVER] Waiting for TCP clients...")
        while True:
            client_sock, addr = self.tcp_sock.accept()
            threading.Thread(target=self.handle_client, args=(client_sock, addr), daemon=True).start()

    def handle_client(self, sock, addr):
        try:
            # First message from client should be "HELLO|name|udp_port"
            data = sock.recv(1024).decode(errors="ignore")
            if not data:
                sock.close()
                return
            parts = data.strip().split("|")
            if parts[0] != "HELLO" or len(parts) < 3:
                sock.sendall("ERR|Bad hello\n".encode())
                sock.close()
                return
            name = parts[1]
            try:
                client_udp_port = int(parts[2])
            except:
                client_udp_port = None

            with self.clients_lock:
                self.clients[sock] = (name, addr)
                if client_udp_port:
                    self.udp_clients.add((addr[0], client_udp_port))

            welcome = f"[SERVER] {name} connected from {addr[0]}:{addr[1]}\n"
            print(welcome.strip())
            self.log(welcome)
            self.broadcast_text(f"[SERVER NOTICE] {name} joined the call.\n", exclude_sock=None)

            # Listen for incoming chat messages
            while True:
                msg = sock.recv(4096).decode(errors="ignore")
                if not msg:
                    break
                msg = msg.strip()
                if msg:
                    # Log and broadcast
                    logline = f"[{timestamp()}] {name}: {msg}\n"
                    print(logline.strip())
                    self.log(logline)
                    self.broadcast_text(f"{name}: {msg}\n", exclude_sock=None)
        except Exception as e:
            print("[SERVER] client handler error:", e)
        finally:
            with self.clients_lock:
                info = self.clients.pop(sock, None)
                if info:
                    name = info[0]
                    self.broadcast_text(f"[SERVER NOTICE] {name} disconnected.\n", exclude_sock=None)
                    print(f"[SERVER] {name} disconnected.")
            sock.close()

    def broadcast_text(self, text, exclude_sock=None):
        with self.clients_lock:
            for c in list(self.clients.keys()):
                if c is exclude_sock:
                    continue
                try:
                    c.sendall(("MSG|" + text).encode())
                except Exception:
                    # remove dead
                    self.clients.pop(c, None)

    def udp_loop(self, udp_sock):
        print("[SERVER] UDP audio relay running...")
        while True:
            try:
                data, addr = udp_sock.recvfrom(65536)
                # Add sender's udp addr if not present
                # The client should have announced its UDP port via HELLO
                # Broadcast received audio to all known udp clients except sender
                for dest in list(self.udp_clients):
                    if dest[0] == addr[0] and dest[1] == addr[1]:
                        continue
                    try:
                        udp_sock.sendto(data, dest)
                    except Exception:
                        pass
            except Exception as e:
                print("[SERVER] udp loop error:", e)

    def log(self, text):
        with open(self.log_file, "a", encoding="utf-8") as f:
            f.write(text)

# --------------------
# Client implementation
# --------------------
class Client:
    def __init__(self, server_ip, tcp_port=5001, udp_port=6001):
        self.server_ip = server_ip
        self.tcp_port = tcp_port
        self.server_udp_port = udp_port
        self.tcp_sock = None
        self.udp_sock = None
        self.name = None
        self.running = True
        self.p = pyaudio.PyAudio()
        # audio streams will be created when needed
        # speech recognizer
        self.recognizer = sr.Recognizer()
        self.transcript_file = None

    def start(self):
        print("[CLIENT] Starting client...")
        self.name = input("Masukkan nama / identitas: ").strip() or f"User{int(time.time())}"
        # Create TCP socket and connect
        self.tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_sock.connect((self.server_ip, self.tcp_port))

        # Create UDP socket on random local port and bind
        self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_sock.bind(("0.0.0.0", 0))
        local_udp_port = self.udp_sock.getsockname()[1]

        # Send HELLO including UDP port
        hello = f"HELLO|{self.name}|{local_udp_port}"
        self.tcp_sock.sendall(hello.encode())

        # Prepare transcript file
        safe_name = "".join(c for c in self.name if c.isalnum() or c in (" ", "_", "-")).strip()
        fname = f"transcript_{safe_name}_{timestamp()}.txt"
        self.transcript_file = fname
        open(self.transcript_file, "a", encoding="utf-8").close()
        print(f"[CLIENT] Transcript akan disimpan di: {self.transcript_file}")

        # Start thread to receive TCP messages (from server)
        threading.Thread(target=self.tcp_receive_loop, daemon=True).start()
        # Start thread to receive UDP audio and play it
        threading.Thread(target=self.udp_receive_play_loop, daemon=True).start()

        # Main menu loop
        self.menu_loop()

    def tcp_receive_loop(self):
        while self.running:
            try:
                data = self.tcp_sock.recv(8192).decode(errors="ignore")
                if not data:
                    print("[CLIENT] Terputus dari server.")
                    self.running = False
                    break
                # Server prefix MSG|text
                if data.startswith("MSG|"):
                    content = data[4:]
                    print("\n" + content.strip())
                    # keep transcript on client as well (incoming)
                    self.append_transcript("[INCOMING] " + content.strip())
                else:
                    print("\n" + data.strip())
            except Exception:
                self.running = False
                break

    def udp_receive_play_loop(self):
        # Setup playback stream
        stream_out = self.p.open(format=FORMAT,
                                channels=CHANNELS,
                                rate=RATE,
                                output=True,
                                frames_per_buffer=CHUNK)
        while self.running:
            try:
                data, addr = self.udp_sock.recvfrom(65536)
                if data:
                    stream_out.write(data)
            except Exception:
                time.sleep(0.01)
                continue
        try:
            stream_out.stop_stream()
            stream_out.close()
        except:
            pass

    def menu_loop(self):
        print("\n--- MENU ---")
        print("1) Push-to-talk (rekam & transkrip otomatis)")
        print("2) Ketik pesan teks manual")
        print("3) Keluar")
        while self.running:
            try:
                choice = input("\nPilih (1/2/3): ").strip()
            except KeyboardInterrupt:
                choice = "3"
            if choice == "1":
                self.push_to_talk()
            elif choice == "2":
                self.type_message()
            elif choice == "3":
                self.shutdown()
            else:
                print("Pilihan tidak valid.")

    def push_to_talk(self):
        print("Siap merekam. Bicara setelah suara 'Mulai rekam' (maks 8s).")
        # We'll record from microphone using pyaudio, send raw frames to server (UDP),
        # and also perform speech recognition (recognizer) on the captured audio chunk.

        # Use sr.Microphone + recognizer to capture audio for speech-to-text
        mic = sr.Microphone(sample_rate=RATE)
        with mic as source:
            self.recognizer.adjust_for_ambient_noise(source, duration=0.6)
            print("Mulai rekam... (harap bicara jelas)")
            try:
                audio_data = self.recognizer.listen(source, timeout=5, phrase_time_limit=MAX_RECORD_SECONDS)
            except sr.WaitTimeoutError:
                print("Tidak ada suara terdeteksi.")
                return

        # Get raw audio bytes in WAV raw frame
        raw_bytes = audio_data.get_raw_data()  # PCM16 bytes at RATE
        # Send raw bytes via UDP to server
        try:
            self.udp_sock.sendto(raw_bytes, (self.server_ip, self.server_udp_port))
        except Exception as e:
            print("Gagal kirim audio UDP:", e)

        # Do dual recognizer: try English then Indonesian
        text = None
        try:
            text = self.recognizer.recognize_google(audio_data, language="en-US")
        except sr.UnknownValueError:
            pass
        except sr.RequestError as e:
            print("Speech-to-text request error:", e)

        if not text:
            try:
                text = self.recognizer.recognize_google(audio_data, language="id-ID")
            except sr.UnknownValueError:
                print("🙉 Tidak terdengar jelas (gagal transkrip).")
            except sr.RequestError as e:
                print("Speech-to-text request error:", e)

        if text:
            display = f"(You said) {text}"
            print(display)
            # Send as chat message to server
            try:
                self.tcp_sock.sendall((text + "\n").encode())
            except Exception:
                pass
            # Save to local transcript file with timestamp and identity
            self.append_transcript(f"[{timestamp()}] {self.name}: {text}")
        else:
            print("Tidak ada transkrip yang dihasilkan.")

    def type_message(self):
        msg = input("Tulis pesan: ").strip()
        if msg:
            try:
                self.tcp_sock.sendall((msg + "\n").encode())
            except Exception:
                print("Gagal mengirim pesan.")
            self.append_transcript(f"[{timestamp()}] {self.name}: {msg}")

    def append_transcript(self, text_line):
        with open(self.transcript_file, "a", encoding="utf-8") as f:
            f.write(text_line + "\n")

    def shutdown(self):
        print("[CLIENT] Keluar...")
        self.running = False
        try:
            self.tcp_sock.close()
        except:
            pass
        try:
            self.udp_sock.close()
        except:
            pass
        try:
            self.p.terminate()
        except:
            pass
        sys.exit(0)

# --------------------
# Argparse and entry
# --------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["server", "client"], help="server or client")
    ap.add_argument("--tcp-port", type=int, default=5001)
    ap.add_argument("--udp-port", type=int, default=6001)
    ap.add_argument("--server-ip", type=str, default="127.0.0.1", help="client: server ip")
    args = ap.parse_args()

    if args.mode == "server":
        srv = Server(tcp_port=args.tcp_port, udp_port=args.udp_port)
        srv.start()
    else:
        cl = Client(server_ip=args.server_ip, tcp_port=args.tcp_port, udp_port=args.udp_port)
        cl.start()

if __name__ == "__main__":
    main()
