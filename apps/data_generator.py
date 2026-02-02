import socket
import time
import random
from datetime import datetime

HOST = '0.0.0.0'
PORT = 9998

PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}", flush=True)
print("En attente de connexion Spark Streaming...", flush=True)

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}", flush=True)

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur", flush=True)
except Exception as e:
    print(f"Erreur: {e}", flush=True)
finally:
    try:
        conn.close()
    except:
        pass
    server_socket.close()
