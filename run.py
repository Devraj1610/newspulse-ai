"""Start the whole project:  python run.py            (news service + gateway + dashboard + Cosmitude bot)
                              python run.py --no-bot   (without the Cosmitude bot)

In production/containers, honors:
  PORT              Public gateway port (default 8080; also falls back to GATEWAY_PORT)
  NEWS_BACKEND_PORT Internal news service port (default 8000)
  ENABLE_BOT        Set false/0 to disable bot.py (same as --no-bot)
"""
import os
import signal
import socket
import subprocess
import sys
import time


def _wait_for_port(host: str, port: int, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.2)
    return False


def _bool_env(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off")


def _load_dotenv_into_env(path=".env"):
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, _, v = line.partition("=")
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except FileNotFoundError:
        pass


def main():
    _load_dotenv_into_env()
    gateway_port = str(os.environ.get("PORT") or os.environ.get("GATEWAY_PORT") or "8080")
    news_port = str(os.environ.get("NEWS_BACKEND_PORT") or "8000")
    news_host = os.environ.get("NEWS_BACKEND_HOST") or "127.0.0.1"
    enable_bot = ("--no-bot" not in sys.argv) and _bool_env("ENABLE_BOT", True)

    child_env = os.environ.copy()
    child_env["PYTHONUNBUFFERED"] = "1"
    child_env["PORT"] = gateway_port
    child_env["GATEWAY_PORT"] = gateway_port
    child_env["NEWS_BACKEND_PORT"] = news_port
    child_env["NEWS_BACKEND_HOST"] = news_host
    child_env.setdefault("BACKEND_URL", f"http://{news_host}:{news_port}")
    child_env.setdefault("GATEWAY_URL", f"http://127.0.0.1:{gateway_port}")

    procs: list[subprocess.Popen] = []
    stopping = False

    def _shutdown(_signum=None, _frame=None):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        for p in reversed(procs):
            if p.poll() is None:
                try:
                    p.terminate()
                except Exception:
                    pass
        deadline = time.time() + 8.0
        for p in reversed(procs):
            remaining = max(0.1, deadline - time.time())
            if p.poll() is None:
                try:
                    p.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    try:
                        p.kill()
                    except Exception:
                        pass

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        # 1. Internal news backend
        procs.append(subprocess.Popen([sys.executable, "news_backend.py"], env=child_env))
        _wait_for_port(news_host, int(news_port), timeout=8.0)

        # 2. Public gateway
        procs.append(subprocess.Popen([sys.executable, "gateway.py"], env=child_env))
        _wait_for_port("127.0.0.1", int(gateway_port), timeout=8.0)

        # 3. Optional Cosmitude bot
        if enable_bot:
            procs.append(subprocess.Popen([sys.executable, "bot.py"], env=child_env))
        else:
            print("[run.py] Cosmitude bot disabled (ENABLE_BOT=false or --no-bot).")

        print(f"\nDashboard: http://localhost:{gateway_port}   (Ctrl+C to stop everything)\n")
        while not stopping:
            time.sleep(1)
            for p in procs:
                if p.poll() is not None:
                    print(f"[run.py] Child exited with code {p.returncode}; stopping all.")
                    _shutdown()
                    sys.exit(p.returncode or 1)
    except KeyboardInterrupt:
        pass
    finally:
        _shutdown()


if __name__ == "__main__":
    main()
