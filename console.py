import asyncio
import os
import queue
import sys
import threading

_lock = threading.Lock()
_prompt = threading.Lock()
_state: dict = {"started": False, "ended": False, "answer": None, "listener": None,
                "prompt": "", "kind": "", "queued": {}}


class Cancelled(Exception):
    pass


_CANCEL = object()


def _deliver(line: str | None):
    with _lock:
        if line is None:
            _state["ended"] = True
        answer, listener = _state["answer"], _state["listener"]
    if answer and line is not None:
        answer.put(line)
    if listener and (line is None or not answer):
        loop, lines = listener
        try:
            loop.call_soon_threadsafe(lines.put_nowait, line)
        except RuntimeError:
            pass


def _read():
    try:
        encoding = sys.stdin.encoding or "utf-8"
        with open(sys.stdin.fileno(), "rb", buffering=0, closefd=False) as raw:
            pending = b""
            while True:
                chunk = raw.read(4096)
                if not chunk:
                    break
                *lines, pending = (pending + chunk).split(b"\n")
                for line in lines:
                    _deliver(line.decode(encoding, "replace").strip("\r\ufeff"))
            if pending:
                _deliver(pending.decode(encoding, "replace").strip("\r\ufeff"))
    except (OSError, ValueError, AttributeError):
        pass
    _deliver(None)


def _start() -> bool:
    with _lock:
        if _state["started"]:
            return False
        _state["started"] = True
    threading.Thread(target=_read, name="console", daemon=True).start()
    return True


def listen() -> asyncio.Queue:
    lines: asyncio.Queue = asyncio.Queue()
    with _lock:
        _state["listener"] = asyncio.get_running_loop(), lines
        if _state["ended"]:
            lines.put_nowait(None)
    _start()
    return lines


def _is_terminal() -> bool:
    try:
        return sys.stdin.isatty()
    except (AttributeError, ValueError):
        return False


def _set_echo(on: bool):
    try:
        if os.name == "nt":
            import ctypes
            import msvcrt
            handle, mode = msvcrt.get_osfhandle(sys.stdin.fileno()), ctypes.c_ulong()
            kernel = ctypes.windll.kernel32
            if kernel.GetConsoleMode(ctypes.c_void_p(handle), ctypes.byref(mode)):
                kernel.SetConsoleMode(ctypes.c_void_p(handle), mode.value | 4 if on else mode.value & ~4)
        else:
            import termios
            settings = termios.tcgetattr(sys.stdin)
            settings[3] = settings[3] | termios.ECHO if on else settings[3] & ~termios.ECHO
            termios.tcsetattr(sys.stdin, termios.TCSANOW, settings)
    except Exception:
        pass


def _wait(answer: queue.Queue, stop: threading.Event | None) -> str:
    while True:
        try:
            line = answer.get(timeout=0.3)
        except queue.Empty:
            if stop and stop.is_set():
                raise Cancelled("cancelled") from None
            continue
        if line is _CANCEL:
            raise Cancelled("cancelled")
        if line is None:
            raise EOFError("there is no terminal to type in")
        return line


def pending_prompt() -> dict:
    """What the login thread is waiting for, for the panel/API.

    Only the prompt/kind are exposed, never an answer already typed.
    """
    with _lock:
        return {"waiting": _state["answer"] is not None,
                "prompt": _state.get("prompt") or "",
                "kind": _state.get("kind") or ""}


def queue_answer(line: str, kind: str) -> bool:
    """Queue a panel answer for the next ask() of this kind.

    The panel can click in the gap between the verify state being
    published (waiting=resend/choice/code) and the login thread
    registering its ask(); without this the click hit "nothing is
    waiting" and did nothing, even though verification was on screen.
    Only resend/choice answers are queued -- never a code, which
    could go stale and be consumed by a later prompt.
    """
    if not kind or (kind == "code" and line != "resend"):
        return False
    with _lock:
        _state.setdefault("queued", {})[kind] = str(line)
    return True


def submit_answer(line: str, kind: str | None = None) -> bool:
    """Deliver an answer from the panel to a waiting ask().

    The value goes straight to the waiting login thread: it is not
    logged, stored, or echoed back. Returns False when nothing (or a
    different kind of prompt) is waiting.
    """
    with _lock:
        answer = _state["answer"]
        if answer is None or (kind is not None and _state.get("kind") != kind):
            return False
    answer.put(str(line))
    return True


def cancel_pending() -> bool:
    """Wake a waiting ask() with Cancelled (panel asked for a new QR).

    Cancelling the asyncio task alone does not stop the login thread:
    it is blocked in ask() inside to_thread and the await only returns
    when the thread does, so the old verification prompt stayed alive
    forever and no new QR process ever started. Also drops queued
    panel answers so a stale 'resend' cannot leak into the next login.
    """
    with _lock:
        _state["queued"] = {}
        answer = _state["answer"]
    if answer is None:
        return False
    answer.put(_CANCEL)
    return True


def ask(prompt: str, stop: threading.Event | None = None, hidden: bool = False,
        kind: str = "") -> str:
    hidden = hidden and _is_terminal()
    while not _prompt.acquire(timeout=0.3):
        if stop and stop.is_set():
            raise Cancelled("cancelled")
    answer: queue.Queue = queue.Queue()
    try:
        with _lock:
            queued = _state.setdefault("queued", {}).pop(kind, None) if kind else None
            if queued is not None:
                return queued
            # No terminal (Docker stdin closed/EOF) must not kill the
            # verification: the panel answers through submit_answer().
            _state["answer"] = answer
            _state["prompt"] = prompt
            _state["kind"] = kind
        if hidden:
            _set_echo(False)
        if not _start() and hidden and os.name == "nt":
            print("press Enter first, then type it (it won't be shown)", flush=True)
            line = _wait(answer, stop)
            if line:
                return line
        print(prompt, end="", flush=True)
        return _wait(answer, stop)
    finally:
        with _lock:
            _state["answer"] = None
            _state["prompt"] = ""
            _state["kind"] = ""
        if hidden:
            _set_echo(True)
            print()
        _prompt.release()
