"""TLS-secured Distributed Job Queue Server using TCP sockets and multithreading."""

import argparse
import os
import socket
import ssl
import threading
import time
from pathlib import Path
from queue import Queue

BASE_DIR = Path(__file__).resolve().parent

job_queue: Queue = Queue()
job_results: dict[str, str] = {}
processing_jobs: dict[str, str] = {}

lock = threading.Lock()
worker_count = 0


def get_thread_info() -> str:
    return f"[THREAD {threading.get_ident()} | {threading.current_thread().name}]"


def handle_client(conn: ssl.SSLSocket, first_data: str, addr: tuple) -> None:
    print(f"{get_thread_info()} CLIENT connected from {addr}")
    buffer = first_data.strip() + "\n"

    while True:
        try:
            if "\n" not in buffer:
                data = conn.recv(1024).decode()
                if not data:
                    break
                buffer += data

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()

                if line.startswith("SUBMIT:"):
                    parts = line.split(":", 2)
                    if len(parts) != 3:
                        conn.sendall(b"ERROR:INVALID_SUBMIT\n")
                        continue
                    _, job_id, task = parts
                    job_queue.put((job_id, task))
                    print(f"{get_thread_info()} Job received -> {job_id}: {task}")
                    conn.sendall(f"ACK:{job_id}\n".encode())

                elif line.startswith("GET_RESULT:"):
                    _, job_id = line.split(":", 1)
                    with lock:
                        result = job_results.get(job_id, "NOT_READY")
                    print(f"{get_thread_info()} Result requested for {job_id}")
                    conn.sendall(f"RESULT:{job_id}:{result}\n".encode())

        except Exception as e:
            print(f"{get_thread_info()} CLIENT error: {e}")
            break

    print(f"{get_thread_info()} CLIENT disconnected {addr}")
    conn.close()


def handle_worker(conn: ssl.SSLSocket, addr: tuple, worker_id: str) -> None:
    print(f"{get_thread_info()} WORKER {worker_id} connected from {addr}")
    current_job = None
    buffer = ""

    try:
        while True:
            if not job_queue.empty():
                job_id, task = job_queue.get()
                with lock:
                    processing_jobs[job_id] = task
                    current_job = (job_id, task)
                print(f"{get_thread_info()} Assigned {job_id} -> {worker_id}")
                conn.sendall(f"JOB:{job_id}:{task}\n".encode())
            else:
                conn.sendall(b"NO_JOB\n")
                time.sleep(1)
                continue

            while True:
                data = conn.recv(1024).decode()
                if not data:
                    raise ConnectionError("Worker disconnected")
                buffer += data

                if "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    line = line.strip()

                    if line.startswith("DONE:"):
                        parts = line.split(":", 2)
                        if len(parts) == 3:
                            _, done_id, result = parts
                            with lock:
                                job_results[done_id] = result
                                processing_jobs.pop(done_id, None)
                                current_job = None
                            print(f"{get_thread_info()} {worker_id} DONE ({done_id}) -> {result}")
                        break

    except Exception as e:
        print(f"{get_thread_info()} WORKER error: {e}")
        if current_job is not None:
            with lock:
                processing_jobs.pop(current_job[0], None)
            job_queue.put(current_job)
            print(f"{get_thread_info()} Re-queued job {current_job[0]}")

    print(f"{get_thread_info()} WORKER {worker_id} disconnected")
    conn.close()


def identify_connection(conn: ssl.SSLSocket, addr: tuple) -> None:
    global worker_count
    print(f"{get_thread_info()} New connection from {addr}")

    try:
        data = conn.recv(1024).decode().strip()

        if data == "WORKER":
            with lock:
                worker_count += 1
                worker_id = f"W{worker_count}"
                total = worker_count
            print(f"{get_thread_info()} Worker connected | Total: {total}")

            try:
                handle_worker(conn, addr, worker_id)
            finally:
                with lock:
                    worker_count -= 1
                    total = worker_count
                print(f"{get_thread_info()} Worker disconnected | Total: {total}")
        else:
            print(f"{get_thread_info()} Client identified")
            handle_client(conn, data, addr)

    except Exception as e:
        print(f"{get_thread_info()} Connection error: {e}")
        conn.close()


def start_server(host: str, port: int, certfile: Path, keyfile: Path) -> None:
    if not certfile.exists() or not keyfile.exists():
        raise FileNotFoundError(
            f"TLS certificate/key not found ({certfile}, {keyfile}). Run `python generate_cert.py` first."
        )

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certfile=str(certfile), keyfile=str(keyfile))

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(10)

    print(f"TLS Job Queue Server listening on {host}:{port}")

    try:
        while True:
            client_sock, addr = server.accept()
            try:
                conn = context.wrap_socket(client_sock, server_side=True)
                thread = threading.Thread(
                    target=identify_connection,
                    args=(conn, addr),
                    daemon=True,
                )
                thread.start()
                print(f"{get_thread_info()} Spawned thread {thread.name}")
            except Exception as e:
                print(f"{get_thread_info()} SSL error: {e}")
                client_sock.close()
    except KeyboardInterrupt:
        print("\nShutting down server...")
    finally:
        server.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the TLS-secured Distributed Job Queue Server.")
    parser.add_argument("--host", default=os.environ.get("SERVER_HOST", "0.0.0.0"), help="Bind host (default: 0.0.0.0).")
    parser.add_argument("--port", type=int, default=int(os.environ.get("SERVER_PORT", "5001")), help="Bind port (default: 5001).")
    args = parser.parse_args()
    start_server(args.host, args.port, BASE_DIR / "server.crt", BASE_DIR / "server.key")


if __name__ == "__main__":
    main()
