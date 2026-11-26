"""Lifecycle helper for real, separate service processes (demo and tests)."""
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

import grpc
from server import PORTS

ROOT = Path(__file__).resolve().parent


def open_channel(target):
    return grpc.insecure_channel(target, options=[
        ("grpc.initial_reconnect_backoff_ms", 100),
        ("grpc.min_reconnect_backoff_ms", 100),
        ("grpc.max_reconnect_backoff_ms", 500),
    ])


class Cluster:
    def __init__(self, *, dynamic_ports=False, log_dir=None, dependency_timeout=0.5):
        self.ports = dict(PORTS)
        if dynamic_ports:
            # Hold all sockets until all distinct ephemeral ports have been selected.
            sockets = []
            try:
                for name in PORTS:
                    sock = socket.socket()
                    sockets.append(sock)
                    sock.bind(("127.0.0.1", 0))
                    self.ports[name] = sock.getsockname()[1]
            finally:
                for sock in sockets:
                    sock.close()
        self.temporary = tempfile.TemporaryDirectory(prefix="charging-") if log_dir is None else None
        self.log_dir = Path(self.temporary.name if self.temporary else log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.dependency_timeout = dependency_timeout
        self.processes = {}
        self.logs = {}

    def target(self, name):
        return f"127.0.0.1:{self.ports[name]}"

    def start(self, name, *, delay_seconds=0):
        if name in self.processes:
            raise RuntimeError(f"{name} laeuft bereits")
        handle = (self.log_dir / f"{name}.log").open("a", encoding="utf-8")
        command = [sys.executable, "-u", str(ROOT / "server.py"), name,
                   "--port", str(self.ports[name]),
                   "--point-target", self.target("point"),
                   "--tariff-target", self.target("tariff"),
                   "--session-target", self.target("session"),
                   "--dependency-timeout", str(self.dependency_timeout),
                   "--delay-seconds", str(delay_seconds)]
        options = {"creationflags": subprocess.CREATE_NO_WINDOW} if sys.platform == "win32" else {}
        try:
            process = subprocess.Popen(command, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT, **options)
        except BaseException:
            handle.close()
            raise
        self.processes[name], self.logs[name] = process, handle
        with open_channel(self.target(name)) as channel:
            try:
                grpc.channel_ready_future(channel).result(timeout=10)
            except grpc.FutureTimeoutError:
                self.stop(name)
                raise RuntimeError(f"{name} startet nicht; siehe {self.log_dir / (name + '.log')}") from None
        if process.poll() is not None:
            self.stop(name)
            raise RuntimeError(f"{name} beendet; Port eventuell bereits belegt")

    def stop(self, name):
        process = self.processes.pop(name, None)
        if process is not None:
            if sys.platform == "win32" and process.poll() is None:
                # Windows venv interpreters may use a launcher + interpreter child.
                # Stop only this owned process tree, not unrelated Python processes.
                subprocess.run(["taskkill", "/PID", str(process.pid), "/T", "/F"],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                               creationflags=subprocess.CREATE_NO_WINDOW, timeout=5)
            elif process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
            self.logs.pop(name).close()

    def __enter__(self):
        try:
            for name in ("point", "tariff", "session", "metering"):
                self.start(name)
        except BaseException:
            self.close()
            raise
        return self

    def close(self):
        for name in list(reversed(self.processes)):
            self.stop(name)
        if self.temporary:
            # Windows may briefly retain an exited process's redirected log handle.
            for attempt in range(20):
                try:
                    self.temporary.cleanup()
                    break
                except PermissionError:
                    if attempt == 19:
                        raise
                    time.sleep(0.1)

    def __exit__(self, *_):
        self.close()
