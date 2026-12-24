"""Email delivery service for News Pulse authentication and notifications.

Supports:
  - EMAIL_MODE=smtp     -> real delivery over SMTP (STARTTLS or SSL)
  - EMAIL_MODE=console  -> logs messages safely to stdout and appends to an
                           optional in-process capture hook used by tests

Never exposes secrets or tokens via HTTP responses.
"""

import os
import smtplib
import threading
import time
from email.message import EmailMessage
from typing import Callable, Optional

_capture_lock = threading.Lock()
_capture_hook: Optional[Callable[[dict], None]] = None


def set_capture_hook(hook: Optional[Callable[[dict], None]]):
    """Register (or clear) a test capture callback for outgoing emails."""
    global _capture_hook
    with _capture_lock:
        _capture_hook = hook


def _get_mode() -> str:
    return os.environ.get("EMAIL_MODE", "console").strip().lower()


def _base_url() -> str:
    return os.environ.get("APP_BASE_URL", "http://localhost:8080").rstrip("/")


def send_email(to_email: str, subject: str, text_body: str, html_body: str = "", category: str = "auth") -> bool:
    """Send an email using the configured EMAIL_MODE. Returns True on success."""
    from_addr = os.environ.get("SMTP_FROM", "no-reply@example.com").strip() or "no-reply@example.com"
    mode = _get_mode()

    record = {
        "to": to_email,
        "from": from_addr,
        "subject": subject,
        "text": text_body,
        "html": html_body,
        "category": category,
        "ts": int(time.time()),
        "mode": mode,
    }

    with _capture_lock:
        hook = _capture_hook
    if hook is not None:
        hook(record)
        return True

    if mode != "smtp":
        # Console mode for local development — never log raw credentials.
        print(f"[email:{mode}] To={to_email} | Subject={subject}\n{text_body}\n{'-' * 48}")
        return True

    host = os.environ.get("SMTP_HOST", "").strip()
    port = int(os.environ.get("SMTP_PORT", "587"))
    user = os.environ.get("SMTP_USER", "").strip()
    password = os.environ.get("SMTP_PASS", "")
    use_tls = os.environ.get("SMTP_USE_TLS", "true").strip().lower() in ("1", "true", "yes")
    use_ssl = os.environ.get("SMTP_USE_SSL", "false").strip().lower() in ("1", "true", "yes")

    if not host:
        print("[email:smtp] SMTP_HOST is not configured; email not sent.")
        return False

    msg = EmailMessage()
    msg["From"] = from_addr
    msg["To"] = to_email
    msg["Subject"] = subject
    msg.set_content(text_body)
    if html_body:
        msg.add_alternative(html_body, subtype="html")

    try:
        if use_ssl:
            with smtplib.SMTP_SSL(host, port, timeout=15) as server:
                if user and password:
                    server.login(user, password)
                server.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=15) as server:
                server.ehlo()
                if use_tls:
                    server.starttls()
                    server.ehlo()
                if user and password:
                    server.login(user, password)
                server.send_message(msg)
        return True
    except Exception as exc:
        print(f"[email:smtp] delivery failed ({type(exc).__name__}): {exc}")
        return False


def send_verification_email(to_email: str, username: str, token: str) -> bool:
    link = f"{_base_url()}/?verify_token={token}"
    subject = "Verify your News Pulse email"
    text = f"{link}"
    return send_email(to_email, subject, text, category="verify_email")


def send_duplicate_signup_notice(to_email: str, reset_token: str) -> bool:
    reset_link = f"{_base_url()}/?reset_token={reset_token}"
    subject = "News Pulse account notice"
    text = (
        "An account with this email already exists and was not changed.\n"
        f"{reset_link}"
    )
    return send_email(to_email, subject, text, category="duplicate_signup")


def send_password_reset_email(to_email: str, reset_token: str) -> bool:
    link = f"{_base_url()}/?reset_token={reset_token}"
    subject = "Reset your News Pulse password"
    text = f"{link}"
    return send_email(to_email, subject, text, category="reset_password")


def send_alert_email(to_email: str, username: str, title: str, body: str, topic: str, priority: str, url: str = "") -> bool:
    tag = "[IMPORTANT] " if priority == "important" else ""
    subject = f"{tag}News Pulse Alert ({topic}): {title[:80]}"
    link_line = f"\nRead more: {url}\n" if url else "\n"
    manage_url = f"{_base_url()}/"
    text = (
        f"Hi {username},\n\n"
        f"{title}\n"
        f"{body}\n"
        f"{link_line}\n"
        f"Manage your Smart Notification settings in your Personal Dashboard: {manage_url}"
    )
    return send_email(to_email, subject, text, category="notification_instant")


def send_digest_email(to_email: str, username: str, frequency: str, items: list[dict]) -> bool:
    label = "Daily" if frequency == "daily" else "Weekly"
    subject = f"Your News Pulse {label} Digest ({len(items)} update{'s' if len(items) != 1 else ''})"
    lines = [f"Hi {username},", "", f"Here is your {label.lower()} smart notification summary:", ""]
    for idx, it in enumerate(items, start=1):
        prio = " [IMPORTANT]" if it.get("priority") == "important" else ""
        lines.append(f"{idx}. [{it.get('topic', 'news').upper()}]{prio} {it.get('title', '')}")
        if it.get("body"):
            lines.append(f"   {it['body']}")
        if it.get("url"):
            lines.append(f"   {it['url']}")
        lines.append("")
    lines.append(f"Manage your notification preferences: {_base_url()}/")
    return send_email(to_email, subject, "\n".join(lines), category=f"notification_digest_{frequency}")
