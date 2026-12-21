"""Run the example with one Waitress listener and one Guard owner loop."""

import argparse
import asyncio
from collections.abc import Callable
from concurrent.futures import CancelledError, Future
from contextlib import ExitStack
import signal
import socket
import sys
import threading
import time

from waitress import create_server, wasyncore
from waitress.task import ThreadedTaskDispatcher

from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.errors import ResponseTimeoutError, ShutdownError, UnavailableError

from .app import MAX_BODY_SIZE, create_app

HOST = "127.0.0.1"
REQUEST_THREADS = 4
POLL_INTERVAL = 0.05
BRIDGE_TIMEOUT = 5.0


class GuardOwner:
    """Own the Guard lifetime and all calls on one event loop."""

    def __init__(self, config: GuardConfig):
        self._guard = ComputeGuard(config)
        self._thread = threading.Thread(target=self._run_loop, name="flask-guard-owner")
        self._ready: Future[None] = Future()
        self._close_error: BaseException | None = None
        self._lock = threading.Lock()
        self._accepting = False
        self._requests: set[Future[int]] = set()

    def _run_loop(self) -> None:
        try:
            asyncio.run(self._lifetime())
        except BaseException as error:
            if self._ready.done():
                self._close_error = error
            else:
                self._ready.set_exception(error)

    async def _lifetime(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        await self._guard.start()
        with self._lock:
            self._accepting = True
        self._ready.set_result(None)
        try:
            await self._stop.wait()
        finally:
            await self._guard.close()

    def __enter__(self):
        self._thread.start()
        try:
            self._ready.result()
        except BaseException:
            self._thread.join()
            raise
        return self

    def stop_submissions(self) -> None:
        with self._lock:
            self._accepting = False
            requests = tuple(self._requests)
        for future in requests:
            future.cancel()

    def __exit__(self, *_exc) -> None:
        self.stop_submissions()
        try:
            self._loop.call_soon_threadsafe(self._stop.set)
        finally:
            self._thread.join()
            if self._close_error is not None:
                raise ShutdownError("Compute Guard shutdown failed") from self._close_error

    def run(self, work: Callable[[int], int], n: int, disconnected: Callable[[], bool]) -> int:
        deadline = time.monotonic() + BRIDGE_TIMEOUT
        with self._lock:
            if not self._accepting or disconnected():
                raise UnavailableError("Compute Guard unavailable")
            future = asyncio.run_coroutine_threadsafe(self._guard.run(work, n), self._loop)
            self._requests.add(future)
        try:
            while True:
                if disconnected():
                    raise UnavailableError("Client disconnected")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ResponseTimeoutError("Request bridge deadline expired")
                try:
                    return future.result(timeout=min(POLL_INTERVAL, remaining))
                except TimeoutError:
                    if future.done():
                        return future.result()
        except CancelledError:
            raise UnavailableError("Compute Guard unavailable") from None
        finally:
            future.cancel()
            with self._lock:
                self._requests.discard(future)


class RequestDispatcher(ThreadedTaskDispatcher):
    """Keep the thread handles so listener shutdown can verify retirement."""

    def __init__(self):
        super().__init__()
        self._workers: list[threading.Thread] = []

    def start_new_thread(self, target, thread_no) -> None:
        worker = threading.Thread(target=target, name=f"waitress-{thread_no}", args=(thread_no,), daemon=True)
        try:
            worker.start()
        except Exception:
            # Waitress registers the ID before this call and holds its dispatcher lock.
            self.threads.discard(thread_no)
            raise
        self._workers.append(worker)

    def close(self) -> None:
        deadline = time.monotonic() + 5
        self.shutdown(timeout=5)
        for worker in self._workers:
            worker.join(timeout=max(0, deadline - time.monotonic()))
        if self.threads or any(worker.is_alive() for worker in self._workers):
            raise RuntimeError("Waitress request threads did not stop")


def serve(port: int, stop_requested: Callable[[], bool], owner: GuardOwner) -> None:
    with owner, ExitStack() as cleanup:
        if stop_requested():
            return
        listener = cleanup.enter_context(socket.create_server((HOST, port), family=socket.AF_INET))
        sockets = {}
        dispatcher = RequestDispatcher()
        cleanup.callback(wasyncore.close_all, sockets)
        cleanup.callback(dispatcher.close)
        cleanup.callback(owner.stop_submissions)
        create_server(
            create_app(owner), sockets=[listener], map=sockets, _dispatcher=dispatcher,
            threads=REQUEST_THREADS, max_request_body_size=MAX_BODY_SIZE,
            channel_request_lookahead=1,
        )
        dispatcher.set_thread_count(REQUEST_THREADS)
        print(f"Serving on http://{HOST}:{listener.getsockname()[1]}", flush=True)
        # Waitress's run() handles interrupts itself. The pinned listener loop
        # lets this launcher settle its request waiters before stopping Waitress.
        while not stop_requested():
            if not sockets:
                raise RuntimeError("Waitress listener stopped unexpectedly")
            wasyncore.loop(timeout=POLL_INTERVAL, map=sockets, count=1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8000, help="IPv4 loopback port (0 picks a free port)")
    args = parser.parse_args(argv)
    interrupted = False

    def interrupt(_signum, _frame):
        nonlocal interrupted
        interrupted = True

    interrupts = [signal.SIGINT]
    if hasattr(signal, "SIGBREAK"):
        interrupts.append(signal.SIGBREAK)
    with ExitStack() as restore_signals:
        for signum in interrupts:
            previous = signal.signal(signum, interrupt)
            restore_signals.callback(signal.signal, signum, previous)
        try:
            owner = GuardOwner(GuardConfig(max_workers=1, max_queue=1, queue_timeout=0.25, response_timeout=3.0))
            serve(args.port, lambda: interrupted, owner)
        except ShutdownError:
            print("Compute Guard shutdown failed", file=sys.stderr)
            return 1
        except Exception:
            print("Flask WSGI launcher failed", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
