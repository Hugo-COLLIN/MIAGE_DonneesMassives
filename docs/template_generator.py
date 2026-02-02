# template_generator.py
import socket
import time
import random
from datetime import datetime

HOST = '0.0.0.0'
PORT = 9998

# TODO: Adapter selon le format de logs demandé
def generate_log():
    # Construire la ligne de log selon le format demandé
    return "LOG_LINE\n"

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur démarré sur {HOST}:{PORT}", flush=True)
print("En attente de connexion...", flush=True)

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}", flush=True)

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    print("\n✓ Arrêt", flush=True)
finally:
    conn.close()
    server_socket.close()
