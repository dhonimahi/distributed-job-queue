"""Tkinter GUI client for the TLS-secured Distributed Job Queue System."""

import argparse
import os
import socket
import ssl
import threading
import time
import tkinter as tk
import uuid
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent


class JobQueueClientApp:
    def __init__(self, root: tk.Tk, host: str, port: int, certfile: Path) -> None:
        self.root = root
        self.host = host
        self.port = port
        self.running = True
        self.lock = threading.Lock()
        self.jobs: list[str] = []
        self.start_times: dict[str, float] = {}
        self.job_tasks: dict[str, str] = {}

        if not certfile.exists():
            raise FileNotFoundError(
                f"Server certificate not found ({certfile}). Copy server.crt from the server or run `python generate_cert.py`."
            )

        self.context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
        self.context.load_verify_locations(str(certfile))

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        threading.Thread(target=self._poll_results, daemon=True).start()

    def _build_ui(self) -> None:
        self.root.title("Distributed Job Queue")
        self.root.geometry("620x500")
        self.root.configure(bg="#121212")

        title = tk.Label(
            self.root,
            text="Distributed Job Queue",
            font=("Segoe UI", 18, "bold"),
            bg="#121212",
            fg="#00ffc8",
        )
        title.pack(pady=(12, 4))

        subtitle = tk.Label(
            self.root,
            text=f"Connected target: {self.host}:{self.port} (TLS)",
            font=("Segoe UI", 9),
            bg="#121212",
            fg="#8b949e",
        )
        subtitle.pack(pady=(0, 8))

        input_frame = tk.Frame(self.root, bg="#121212")
        input_frame.pack(pady=8)

        self.entry = tk.Entry(input_frame, width=36, font=("Segoe UI", 12))
        self.entry.grid(row=0, column=0, padx=6)
        self.entry.bind("<Return>", lambda _event: self.submit_job())

        submit_btn = tk.Button(
            input_frame,
            text="Submit",
            font=("Segoe UI", 10, "bold"),
            bg="#00ffc8",
            fg="black",
            width=10,
            command=self.submit_job,
        )
        submit_btn.grid(row=0, column=1, padx=6)

        result_label = tk.Label(
            self.root,
            text="Results (e.g. 2+3, (10+5)*4, 2**8)",
            font=("Segoe UI", 11, "bold"),
            bg="#121212",
            fg="white",
        )
        result_label.pack(anchor="w", padx=20)

        frame = tk.Frame(self.root)
        frame.pack(padx=20, pady=6, fill="both", expand=True)

        scrollbar = tk.Scrollbar(frame)
        scrollbar.pack(side="right", fill="y")

        self.output = tk.Text(
            frame,
            height=15,
            bg="#1e1e1e",
            fg="white",
            font=("Consolas", 10),
            yscrollcommand=scrollbar.set,
        )
        self.output.pack(fill="both", expand=True)
        scrollbar.config(command=self.output.yview)

        self.output.tag_config("submit", foreground="#00ffc8")
        self.output.tag_config("id", foreground="#aaaaaa")
        self.output.tag_config("done", foreground="#00ff00")
        self.output.tag_config("time", foreground="#ffaa00")
        self.output.tag_config("error", foreground="#ff5555")

    def _append_result(self, task: str, job_id: str, result: str, time_taken: float) -> None:
        self.output.insert(tk.END, f"[DONE] Task: {task}\n", "submit")
        self.output.insert(tk.END, f"ID: {job_id}\n", "id")
        self.output.insert(tk.END, f"Result: {result}\n", "done")
        self.output.insert(tk.END, f"Time: {time_taken} sec\n\n", "time")
        self.output.see(tk.END)

    def submit_job(self) -> None:
        task = self.entry.get().strip()
        if not task:
            return

        job_id = str(uuid.uuid4())[:8]
        try:
            with socket.create_connection((self.host, self.port), timeout=5) as sock:
                with self.context.wrap_socket(sock, server_hostname=self.host) as s:
                    s.sendall(f"SUBMIT:{job_id}:{task}\n".encode())
                    s.recv(1024)

            with self.lock:
                self.job_tasks[job_id] = task
                self.jobs.append(job_id)
                self.start_times[job_id] = time.time()

            self.output.insert(tk.END, f"[SUBMITTED] {task}\n", "submit")
            self.output.insert(tk.END, f"ID: {job_id}\n\n", "id")
            self.output.see(tk.END)
        except Exception as e:
            self.output.insert(tk.END, f"[ERROR] {e}\n\n", "error")
            self.output.see(tk.END)

        self.entry.delete(0, tk.END)

    def _get_result(self, job_id: str) -> str:
        try:
            with socket.create_connection((self.host, self.port), timeout=5) as sock:
                with self.context.wrap_socket(sock, server_hostname=self.host) as s:
                    s.sendall(f"GET_RESULT:{job_id}\n".encode())
                    return s.recv(1024).decode().strip()
        except Exception:
            return "ERROR"

    def _poll_results(self) -> None:
        while self.running:
            with self.lock:
                pending = list(self.jobs)

            for job_id in pending:
                if not self.running:
                    break
                response = self._get_result(job_id)
                if "NOT_READY" not in response and response != "ERROR":
                    end_time = time.time()
                    with self.lock:
                        if job_id not in self.jobs:
                            continue
                        self.jobs.remove(job_id)
                        elapsed = round(end_time - self.start_times.pop(job_id), 2)
                        task = self.job_tasks.pop(job_id, "Unknown")
                    result_val = response.split(":", 2)[-1]
                    self.root.after(0, self._append_result, task, job_id, result_val, elapsed)

            time.sleep(2)

    def _on_close(self) -> None:
        self.running = False
        self.root.destroy()


def main() -> None:
    parser = argparse.ArgumentParser(description="Launch the Distributed Job Queue GUI client.")
    parser.add_argument("--host", default=os.environ.get("SERVER_HOST", "127.0.0.1"), help="Server IP/host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=int(os.environ.get("SERVER_PORT", "5001")), help="Server port (default: 5001).")
    args = parser.parse_args()

    root = tk.Tk()
    JobQueueClientApp(root, args.host, args.port, BASE_DIR / "server.crt")
    root.mainloop()


if __name__ == "__main__":
    main()
