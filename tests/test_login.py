import asyncio
import hashlib
import io
import json
import sqlite3
import subprocess
import sys
import threading
import time

import pytest
from conftest import ROOT, mod

qr, console, main, log = mod("qrlogin"), mod("console"), mod("main"), mod("log")


@pytest.fixture(autouse=True)
def sessions(tmp_path, monkeypatch):
    folder = tmp_path / "session"
    folder.mkdir()
    monkeypatch.setattr(qr, "_SESSION_DIR", str(folder))
    monkeypatch.setattr(mod("client"), "_DB_PATH", str(tmp_path / "messages.db"))
    return folder


@pytest.mark.parametrize("data", [b'[{"name": "a"}]', b"null", b"\xff\xfe\x00", b"", b'{"sessionid": "s", "_meta": 3}'])
def test_damaged_session_files(sessions, data):
    (sessions / "me.json").write_bytes(data)
    assert qr.load_session("me") == ({"sessionid": "s"} if b"_meta" in data else {})


def test_one_broken_account_doesnt_stop_the_others(sessions, monkeypatch):
    class Client:
        def __init__(self, username, managed):
            if username == "bad":
                raise RuntimeError("broken")

        async def run(self):
            await asyncio.Event().wait()
    monkeypatch.setattr(main._pkg, "LttkClient", Client)
    for name in ("bad", "good"):
        (sessions / f"{name}.json").write_text("{}")

    async def go():
        bots = main.BotManager()
        assert [bots.start(n) for n in ("bad", "good")] == [False, True]
        assert bots.running() == ["good"]
        bots.stop("good")
    asyncio.run(go())


def test_stop_and_start_right_away(sessions, monkeypatch):
    class Client:
        def __init__(self, username, managed):
            pass

        async def run(self):
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0.05)
    monkeypatch.setattr(main._pkg, "LttkClient", Client)
    (sessions / "me.json").write_text("{}")

    async def go():
        bots = main.BotManager()
        bots.start("me")
        await asyncio.sleep(0)
        bots.stop("me")
        assert bots.running() == [] and bots.start("me")
        await asyncio.sleep(0.1)
        assert bots.running() == ["me"]
        bots.stop("me")
    asyncio.run(go())


def test_scanned_account_replaces_the_right_one(sessions, monkeypatch):
    class Client:
        def __init__(self, username, managed):
            self.name, self.needs_login, self.logged_in_as = username, username != "bob", ""

        def status(self):
            return {"user_id": {"alice": "1", "bob": "2"}[self.name]}

        async def run(self):
            if self.name == "alice":
                self.logged_in_as = "bob"
                return
            await asyncio.Event().wait()
    monkeypatch.setattr(main._pkg, "LttkClient", Client)
    real = asyncio.sleep
    monkeypatch.setattr(main.asyncio, "sleep", lambda s: real(0.01))
    for name, uid in (("alice", "1"), ("bob", "2")):
        (sessions / f"{name}.json").write_text(json.dumps({"sessionid": name, "multi_sids": f"{uid}%3Ax"}))

    async def go():
        bots = main.BotManager()
        bots.start("alice")
        watchdog = asyncio.create_task(bots.watchdog())
        await real(0.1)
        assert bots.running() == ["bob"]
        watchdog.cancel()
        bots.stop("bob")
    asyncio.run(go())


def test_newer_session_replaces_the_old_file(sessions, monkeypatch):
    monkeypatch.setattr(mod("core.api"), "get_account", lambda ck: {"username": "new"})
    for name, uid in (("old", "1"), ("other", "2")):
        (sessions / f"{name}.json").write_text(json.dumps({"sessionid": name, "multi_sids": f"{uid}%3Ax"}))
    assert qr.save_account({"sessionid": "fresh", "multi_sids": "1%3Ax"}) == "new"
    assert sorted(f.name for f in sessions.iterdir()) == ["new.json", "other.json"]


def test_expired_cookies_are_not_imported(sessions, monkeypatch):
    def expired(cookies):
        raise RuntimeError("Login expired: x")
    monkeypatch.setattr(mod("core.api"), "get_account", expired)
    with pytest.raises(ValueError):
        qr.save_account({"sessionid": "s"}, check=True)
    assert list(sessions.iterdir()) == []


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "utf-16"])
@pytest.mark.parametrize("text", ['{"sessionid": "abc"}', '[{"name": "sessionid", "value": "abc"}]', "a=1; sessionid=abc"])
def test_cookie_file_encodings(tmp_path, encoding, text):
    path = tmp_path / "cookies.json"
    path.write_bytes(text.encode(encoding))
    assert qr.parse_cookies(qr.read_cookie_file(str(path)))[0]["sessionid"] == "abc"


def test_cookies_of_other_sites_are_ignored():
    cookies, _ = qr.parse_cookies(json.dumps([
        {"name": "sessionid", "value": "insta", "domain": ".instagram.com"},
        {"name": "sessionid", "value": "tiktok", "domain": "www.tiktok.com"},
        {"name": "SID", "value": "google", "domain": ".google.com"},
        {"name": "x", "value": "fake", "domain": "eviltiktok.com"}, None,
    ]))
    assert cookies == {"sessionid": "tiktok"}


def test_no_network_doesnt_spin(monkeypatch):
    waits = []

    class Stop(threading.Event):
        def wait(self, timeout=None):
            waits.append(timeout)
            if len(waits) == 5:
                self.set()

    def no_qr(*args):
        raise qr._NoQR()
    monkeypatch.setattr(qr, "_try_login", no_qr)
    assert qr.run("7", Stop()) is None and waits == [5, 10, 20, 40, 60]


def test_logins_are_stopped_one_by_one(monkeypatch):
    monkeypatch.setattr(qr, "_try_login", lambda did, stop, account: stop.wait(5) and None)
    stops = [threading.Event(), threading.Event()]
    threads = [threading.Thread(target=qr.run, args=("7", s), daemon=True) for s in stops]
    for t in threads:
        t.start()
    stops[0].set()
    threads[0].join(2)
    assert not threads[0].is_alive() and threads[1].is_alive()
    stops[1].set()
    threads[1].join(2)


def test_qr_on_an_output_without_blocks(monkeypatch, capsys):
    lines = []
    monkeypatch.setattr(log, "sinks", [lambda level, tag, text: lines.append(text)])

    class Old:
        encoding = "cp1252"

        def isatty(self):
            return False

        def write(self, text):
            text.encode("cp1252")

        def flush(self):
            pass
    monkeypatch.setattr(sys, "stdout", Old())
    qr._print_qr("https://x/qr")
    assert lines[-1] == "open this link on your phone: https://x/qr"


def test_qr_and_link(monkeypatch, capsys):
    pytest.importorskip("qrcode")
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(io.BytesIO(), encoding="utf-8"))
    qr._print_qr("https://x/qr", "alice")
    sys.stdout.flush()
    shown = sys.stdout.buffer.getvalue().decode()
    assert "camera with the account alice" in shown and "█" in shown
    assert shown.strip().endswith("or open this link on your phone: https://x/qr")


def test_chromium_cookies(tmp_path, monkeypatch):
    from Crypto.Cipher import AES
    browser = mod("browsercookies")
    key, host = b"k" * 32, ".tiktok.com"
    monkeypatch.setattr(browser, "_get_chromium_key", lambda b: key)

    def seal(value, bound):
        plain = (hashlib.sha256(host.encode()).digest() if bound else b"") + value
        body, tag = AES.new(key, AES.MODE_GCM, nonce=b"n" * 12).encrypt_and_digest(plain)
        return b"v10" + b"n" * 12 + body + tag
    assert [browser._decrypt_chromium(seal(b"abc", b), "chrome", host) for b in (True, False)] == ["abc", "abc"]
    path = tmp_path / "Cookies"
    db = sqlite3.connect(path)
    db.execute("CREATE TABLE cookies (name, encrypted_value, host_key)")
    db.execute("INSERT INTO cookies VALUES ('sessionid', ?, ?)", (b"v20xxxx", host))
    db.commit()
    db.close()
    monkeypatch.setitem(browser._CHROMIUM_PATHS, "chrome", str(path))
    with pytest.raises(RuntimeError, match="export them"):
        browser.get_tiktok_cookies("chrome")


def test_firefox_while_it_is_open(tmp_path, monkeypatch):
    browser = mod("browsercookies")
    profile = tmp_path / "x.default-release"
    profile.mkdir()
    db = sqlite3.connect(profile / "cookies.sqlite")
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("CREATE TABLE moz_cookies (name, value, host)")
    db.commit()
    db.execute("INSERT INTO moz_cookies VALUES ('sessionid', 'abc', '.tiktok.com')")
    db.commit()
    monkeypatch.setattr(browser, "_FIREFOX_PROFILES", str(tmp_path))
    assert browser.get_tiktok_cookies("firefox") == {"sessionid": "abc"}
    db.close()


_TALK = """
import asyncio, importlib, sys, threading
sys.path.insert(0, {parent!r})
console = importlib.import_module({name!r} + ".console")

async def go():
    lines = console.listen()
    print("got", await lines.get(), flush=True)
    code = await asyncio.to_thread(console.ask, "code: ")
    print("code", code, flush=True)
    print("got", await lines.get(), flush=True)
    print("end", await lines.get(), flush=True)
    # No terminal (EOF) no longer kills ask(): the panel answers.
    threading.Timer(0.2, lambda: console.submit_answer("panel")).start()
    print("again", await asyncio.to_thread(console.ask, "again: "), flush=True)
asyncio.run(go())
"""


def talk(**kw):
    code = _TALK.format(parent=str(ROOT.parent), name=ROOT.name)
    return subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, **kw)


def test_codes_and_commands_dont_mix():
    p = talk(stdin=subprocess.PIPE)
    p.stdin.write("list\n")
    p.stdin.flush()
    assert p.stdout.readline() == "got list\n"
    assert p.stdout.read(6) == "code: "
    p.stdin.write("1234\n")
    p.stdin.flush()
    assert p.stdout.readline() == "code 1234\n"
    p.stdin.write("stop\n")
    p.stdin.close()
    assert p.stdout.read() == "got stop\nend None\nagain: again panel\n" and p.wait(5) == 0


def test_waiting_for_a_code_can_be_cancelled(monkeypatch):
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "ended", False)
    stop = threading.Event()
    threading.Timer(0.1, stop.set).start()
    started = time.monotonic()
    with pytest.raises(console.Cancelled):
        console.ask("code: ", stop)
    assert time.monotonic() - started < 2


def test_console_without_input(monkeypatch):
    async def go():
        monkeypatch.setattr(sys, "stdin", None)
        monkeypatch.setattr(console, "_state", {"started": False, "ended": False, "answer": None, "listener": None})
        return await asyncio.wait_for(console.listen().get(), 2)
    assert asyncio.run(go()) is None


def test_2fa_email_send_failure_waits_resend_then_code(monkeypatch):
    """Rate limit ao enviar não mata o login: aguarda reenviar (botão
    do painel), código errado volta ao campo, certo conclui."""
    import http.cookiejar
    answers = iter(["resend", "000000", "123456"])
    kinds = []
    monkeypatch.setattr(qr, "_ask",
                        lambda prompt, stop, kind="": kinds.append(kind) or next(answers))
    monkeypatch.setattr(qr, "_sign", lambda query, body="", token="": "signed")
    responses = iter([
        {"message": "error", "data": {"description": "maximum number of attempts"}},
        {"message": "success"},
        {"message": "error", "data": {"description": "wrong code"}},
        {"message": "success"},
    ])

    class Resp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return json.dumps(next(responses)).encode()

    class Opener:
        def open(self, req, timeout=0):
            return Resp()

    methods = [{"type": qr._2FA_EMAIL, "pseudo_id": "p1", "info": "g***@x.com"}]
    qr._clear_verify()
    ok = qr._handle_2fa(Opener(), http.cookiejar.CookieJar(), "ticket",
                        "123", methods, "", threading.Event())
    assert ok is True
    assert kinds == ["resend", "code", "code"]
    assert qr.verify_state() == {}


def test_console_submit_answer_only_waiting_kind(monkeypatch):
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "ended", False)
    result = []
    t = threading.Thread(
        target=lambda: result.append(console.ask("code: ", kind="code")))
    t.start()
    for _ in range(50):
        if console.pending_prompt()["waiting"]:
            break
        time.sleep(0.02)
    assert console.pending_prompt()["kind"] == "code"
    assert console.submit_answer("999999", kind="choice") is False
    assert console.submit_answer("123456", kind="code") is True
    t.join(2)
    assert result == ["123456"]


def test_ask_survives_stdin_eof_and_panel_answers(monkeypatch):
    # Docker sem terminal: stdin fecha (ended=True) e a verificação
    # não pode morrer -- o painel responde pelo submit_answer.
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "ended", True)
    monkeypatch.setitem(console._state, "queued", {})
    result = []
    t = threading.Thread(
        target=lambda: result.append(console.ask("resend: ", kind="resend")))
    t.start()
    for _ in range(50):
        if console.pending_prompt()["kind"] == "resend":
            break
        time.sleep(0.02)
    assert console.submit_answer("resend", kind="resend") is True
    t.join(2)
    assert result == ["resend"]


def test_queued_resend_consumed_by_next_ask(monkeypatch):
    # Clique no gap entre estado verify publicado e ask registrado:
    # enfileira e o próximo ask consome, sem sumir.
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "ended", False)
    monkeypatch.setitem(console._state, "queued", {})
    assert console.queue_answer("resend", "resend") is True
    assert console.ask("resend: ", kind="resend") == "resend"
    # Código nunca enfileira (poderia ficar velho).
    assert console.queue_answer("123456", "code") is False


def test_delete_sessions_only_session_files(sessions):
    (sessions / "me.json").write_text('{"sessionid": "x"}')
    (sessions / "keep.txt").write_text("keep")
    qr._set_verify(waiting="resend", error="maximum attempts")
    assert qr.delete_sessions() == ["me"]
    assert not (sessions / "me.json").exists()
    assert (sessions / "keep.txt").exists()
    assert qr.verify_state() == {}
    assert qr.delete_sessions() == []


def test_cancel_pending_acorda_prompt_resend_preso(monkeypatch):
    # Pedir novo QR com prompt de reenvio preso: cancel_pending acorda
    # o ask() com Cancelled e limpa resposta enfileirada velha.
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "queued", {"choice": "1"})
    result = []

    def run_ask():
        try:
            result.append(console.ask("resend: ", kind="resend"))
        except console.Cancelled:
            result.append("cancelled")

    t = threading.Thread(target=run_ask)
    t.start()
    for _ in range(50):
        if console.pending_prompt()["kind"] == "resend":
            break
        time.sleep(0.02)
    assert console.cancel_pending() is True
    t.join(2)
    assert result == ["cancelled"]
    assert console._state["queued"] == {}


def test_restart_login_cancela_prompt_preso_e_inicia_outro(monkeypatch):
    # Regressão 2027-01-01: prompt de reenvio 2FA preso desde 03:33,
    # clicar Pedir novo QR à noite não gerava processo nenhum.
    monkeypatch.setattr(console, "_start", lambda: False)
    monkeypatch.setitem(console._state, "queued", {})
    calls = []

    def fake_run(did, stop):
        calls.append(stop)
        if len(calls) == 1:
            try:
                console.ask("type 'resend': ", stop, kind="resend")
            except console.Cancelled:
                return None
        return None

    monkeypatch.setattr(qr, "run", fake_run)
    monkeypatch.setattr(main.qrlogin, "run", fake_run)

    async def scenario():
        bots = main.BotManager()
        assert bots.add() is True
        for _ in range(100):
            if console.pending_prompt()["kind"] == "resend":
                break
            await asyncio.sleep(0.02)
        assert console.pending_prompt()["kind"] == "resend"
        assert await bots.restart_login() is True
        await asyncio.wait_for(bots._login, timeout=5)

    asyncio.run(scenario())
    assert len(calls) == 2
    assert calls[0].is_set() and not calls[1].is_set()
