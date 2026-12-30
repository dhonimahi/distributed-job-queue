"""TLS-secured Distributed Job Queue Worker with safe arithmetic expression evaluation."""

import argparse
import ast
import operator
import os
import socket
import ssl
import time
import uuid
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent

ALLOWED_BINARY_OPS = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}

ALLOWED_UNARY_OPS = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}


def _safe_eval_node(node: ast.AST) -> int | float:
    if isinstance(node, ast.Expression):
        return _safe_eval_node(node.body)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return node.value
    if isinstance(node, ast.BinOp) and type(node.op) in ALLOWED_BINARY_OPS:
        left = _safe_eval_node(node.left)
        right = _safe_eval_node(node.right)
        if isinstance(node.op, ast.Pow) and abs(right) > 1000:
            raise ValueError("Exponent too large")
        return ALLOWED_BINARY_OPS[type(node.op)](left, right)
    if isinstance(node, ast.UnaryOp) and type(node.op) in ALLOWED_UNARY_OPS:
        return ALLOWED_UNARY_OPS[type(node.op)](_safe_eval_node(node.operand))
    raise ValueError(f"Unsupported expression node: {type(node).__name__}")


def execute_task(task: str) -> str:
    """Safely evaluate an arithmetic expression without executing arbitrary code."""
    try:
        tree = ast.parse(task.strip(), mode="eval")
        result = _safe_eval_node(tree)
        return str(result)
    except Exception:
        return "ERROR"


def start_worker(host: str, port: int, certfile: Path) -> None:
    if not certfile.exists():
        raise FileNotFoundError(
            f"Server certificate not found ({certfile}). Copy server.crt from the server or run `python generate_cert.py`."
        )

    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
    context.load_verify_locations(str(certfile))
    worker_id = str(uuid.uuid4())[:6]

    try:
        with socket.create_connection((host, port)) as sock:
            with context.wrap_socket(sock, server_hostname=host) as s:
                s.sendall(b"WORKER\n")
                print(f"Worker {worker_id} connected to {host}:{port}")
                print("Waiting for jobs...")

                buffer = ""
                while True:
                    data = s.recv(1024).decode()
                    if not data:
                        print("Server disconnected")
                        break

                    buffer += data
                    while "\n" in buffer:
                        line, buffer = buffer.split("\n", 1)
                        line = line.strip()

                        if line.startswith("JOB:"):
                            try:
                                _, job_id, task = line.split(":", 2)
                                print(f"Worker {worker_id} processing {job_id} -> {task}")
                                result = execute_task(task)
                                print(f"Worker {worker_id} completed {job_id} -> {result}")
                                s.sendall(f"DONE:{job_id}:{result}\n".encode())
                            except Exception as e:
                                print(f"Worker {worker_id} parse error: {e}")

                        elif line == "NO_JOB":
                            time.sleep(1)

    except KeyboardInterrupt:
        print(f"\nWorker {worker_id} stopped.")
    except Exception as e:
        print(f"Worker {worker_id} failed to connect: {e}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Start a TLS-secured job queue worker.")
    parser.add_argument("--host", default=os.environ.get("SERVER_HOST", "127.0.0.1"), help="Server IP/host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=int(os.environ.get("SERVER_PORT", "5001")), help="Server port (default: 5001).")
    args = parser.parse_args()
    start_worker(args.host, args.port, BASE_DIR / "server.crt")


if __name__ == "__main__":
    main()
