"""Phase 1 tests: Registration, Gmail canonical uniqueness, passwords (Argon2id),
email verification, duplicate signup notice, login/logout, CSRF, rate limiting,
password reset & session invalidation, and existing gateway smoke tests.

Runs entirely against an isolated temporary SQLite database and an in-process
captured email outbox — never touches news.db or sends real email.
"""

import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import requests

PROJECT_DIR = Path(__file__).resolve().parent.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))


class TestAuthPhase1(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmpdir = tempfile.TemporaryDirectory()
        cls.db_path = str(Path(cls._tmpdir.name) / "test_phase1.db")
        os.environ["DB_PATH"] = cls.db_path
        os.environ["EMAIL_MODE"] = "console"
        os.environ["COOKIE_SECURE"] = "true"
        os.environ["APP_BASE_URL"] = "http://127.0.0.1:18080"
        os.environ["TRUSTED_ORIGINS"] = "http://127.0.0.1:18080,http://localhost:18080"
        os.environ["BREACHED_PW_CHECK"] = "false"
        os.environ["REQUIRE_EMAIL_VERIFICATION"] = "true"
        os.environ["MIN_PASSWORD_LENGTH"] = "12"

        import email_service
        import auth_backend
        import gateway

        cls.email_service = email_service
        cls.auth = auth_backend
        cls.gateway = gateway

        # Disable background pollers' DB pollution if needed; auth uses DB_PATH env
        cls.auth.init_auth_db()

        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), cls.gateway.Gateway)
        cls.port = cls.server.server_address[1]
        cls.base = f"http://127.0.0.1:{cls.port}"
        os.environ["TRUSTED_ORIGINS"] = f"http://127.0.0.1:{cls.port},http://localhost:{cls.port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        os.environ.pop("REQUIRE_EMAIL_VERIFICATION", None)
        os.environ.pop("MIN_PASSWORD_LENGTH", None)
        cls.email_service.set_capture_hook(None)
        cls.server.shutdown()
        cls.server.server_close()
        if getattr(cls.gateway, "_crypto", None) and getattr(cls.gateway._crypto, "_db", None):
            try:
                cls.gateway._crypto._db.close()
            except Exception:
                pass
        try:
            cls._tmpdir.cleanup()
        except OSError:
            pass

    def setUp(self):
        self.sent_emails = []
        self.email_service.set_capture_hook(self.sent_emails.append)
        # Clear tables between tests for deterministic rate limits & uniqueness
        conn = sqlite3.connect(self.db_path)
        conn.execute("DELETE FROM auth_tokens")
        conn.execute("DELETE FROM sessions")
        conn.execute("DELETE FROM rate_limits")
        conn.execute("DELETE FROM users")
        conn.commit()
        conn.close()
        # Reset cookies helper
        self.session = requests.Session()
        self.csrf_token = self._fetch_csrf(self.session)

    def _fetch_csrf(self, sess: requests.Session) -> str:
        r = sess.get(f"{self.base}/api/auth/csrf", timeout=5)
        self.assertEqual(r.status_code, 200)
        self._attach_cookie_even_over_http(r, sess)
        tok = r.json()["csrf_token"]
        self.assertTrue(len(tok) >= 20)
        return tok

    def _post(self, sess: requests.Session, path: str, payload: dict, csrf: str | None = None, origin: str | None = None):
        headers = {"Content-Type": "application/json"}
        if csrf is not None:
            headers["X-CSRF-Token"] = csrf
        if origin is not None:
            headers["Origin"] = origin
        return sess.post(f"{self.base}{path}", json=payload, headers=headers, timeout=5)

    def _extract_token(self, text: str, param: str) -> str:
        m = re.search(rf"[?&]{param}=([A-Za-z0-9_-]+)", text)
        self.assertIsNotNone(m, f"Token param {param} not found in email: {text}")
        return m.group(1)

    def _attach_cookie_even_over_http(self, resp: requests.Response, sess: requests.Session):
        """requests.Session omits Secure cookies on plain http:// in unit tests; extract manually when verifying."""
        set_cookie_hdr = resp.headers.get("Set-Cookie", "")
        for part in resp.raw.headers.getlist("Set-Cookie") if hasattr(resp.raw.headers, "getlist") else [set_cookie_hdr]:
            m = re.match(r"^(np_session|np_csrf)=([^;]*)", part.strip())
            if m:
                sess.cookies.set(m.group(1), m.group(2), domain="127.0.0.1", path="/")

    # ── Google Mail Normalization & Validation ────────────────────────────────
    def test_gmail_canonicalization_and_domain_restriction(self):
        ok, disp, canon, err = self.auth.normalize_gmail("  J.Doe+news@GMAIL.com ")
        self.assertTrue(ok, err)
        self.assertEqual(canon, "jdoe@gmail.com")
        self.assertEqual(disp, "j.doe+news@gmail.com")

        # Variants across gmail.com and googlemail.com must collapse identically
        for variant in (
            "jdoe@gmail.com",
            "JDoe@gmail.com",
            "j.d.o.e+work@gmail.com",
            "jdoe+a+b@gmail.com",
            "J.Doe+tag@googlemail.com",
        ):
            ok, _, c, _ = self.auth.normalize_gmail(variant)
            self.assertTrue(ok, f"Expected accept for {variant!r}")
            self.assertEqual(c, "jdoe@gmail.com")

        # Google Workspace / custom-domain Google accounts must also be accepted
        ok, disp, canon, err = self.auth.normalize_gmail("Student+alerts@University.edu")
        self.assertTrue(ok, err)
        self.assertEqual(disp, "student+alerts@university.edu")
        self.assertEqual(canon, "student@university.edu")

        ok, disp, canon, err = self.auth.normalize_gmail("dev@company.co.uk")
        self.assertTrue(ok, err)
        self.assertEqual(canon, "dev@company.co.uk")

        # Malformed addresses must still be rejected
        for bad in ("bad@@gmail.com", ".dot@gmail.com", "dot.@gmail.com", "a..b@gmail.com", "+tag@gmail.com", "user@localhost", ""):
            ok, _, _, _ = self.auth.normalize_gmail(bad)
            self.assertFalse(ok, f"Expected reject for {bad!r}")

    def test_instant_login_on_signup_and_clean_ui(self):
        with mock.patch.dict(os.environ, {"REQUIRE_EMAIL_VERIFICATION": "false", "MIN_PASSWORD_LENGTH": "1"}):
            # Short / any-length password accepted in default instant mode
            pw = "ab12"
            r_reg = self._post(self.session, "/api/auth/register", {
                "username": "InstantUser", "gmail": "instant.user@googlemail.com", "password": pw,
            }, csrf=self.csrf_token)
            self.assertEqual(r_reg.status_code, 200, r_reg.text)
            body = r_reg.json()
            self.assertTrue(body.get("auto_login"))
            self.assertEqual(body["user"]["username"], "InstantUser")
            self.assertEqual(len(self.sent_emails), 0)  # No verification/login instruction email sent

            self._attach_cookie_even_over_http(r_reg, self.session)
            me = self.session.get(f"{self.base}/api/auth/me", timeout=5).json()
            self.assertTrue(me["authenticated"])
            self.assertFalse(me["require_email_verification"])
            self.assertEqual(me["user"]["gmail"], "instant.user@googlemail.com")

            # Duplicate signup with equivalent gmail.com returns clear 409, sends no email, does NOT log in
            anon = requests.Session()
            anon_csrf = self._fetch_csrf(anon)
            r_dup = self._post(anon, "/api/auth/register", {
                "username": "OtherName", "gmail": "instantuser+x@gmail.com", "password": "xyz",
            }, csrf=anon_csrf)
            self.assertEqual(r_dup.status_code, 409)
            self.assertIn("already exists", r_dup.json()["error"].lower())
            self.assertNotIn("user", r_dup.json())
            self.assertEqual(len(self.sent_emails), 0)

        # UI check: password toggles present, reset password removed, any-length password input
        html = requests.get(f"{self.base}/", timeout=5).text
        self.assertIn("togglePasswordVisibility('loginPassword'", html)
        self.assertIn("togglePasswordVisibility('regPassword'", html)
        self.assertNotIn('id="authForgotForm"', html)
        self.assertNotIn('id="authResetForm"', html)
        self.assertNotIn('Forgot password?', html)
        self.assertNotIn('At least 12 characters', html)
        self.assertNotIn("Only @gmail.com addresses are accepted", html)
        self.assertNotIn("Use at least 12 characters and avoid common or breached passwords.", html)

    def test_username_and_password_policy(self):
        # Empty / too long username rejected
        r = self._post(self.session, "/api/auth/register", {
            "username": "   ", "gmail": "alice@gmail.com", "password": "UniqueStr0ng!Password#42",
        }, csrf=self.csrf_token)
        self.assertEqual(r.status_code, 400)

        r = self._post(self.session, "/api/auth/register", {
            "username": "x" * 51, "gmail": "alice@gmail.com", "password": "UniqueStr0ng!Password#42",
        }, csrf=self.csrf_token)
        self.assertEqual(r.status_code, 400)

        # Short password rejected
        r = self._post(self.session, "/api/auth/register", {
            "username": "Alice", "gmail": "alice@gmail.com", "password": "Short1!",
        }, csrf=self.csrf_token)
        self.assertEqual(r.status_code, 400)

        # Common password rejected
        r = self._post(self.session, "/api/auth/register", {
            "username": "Alice", "gmail": "alice@gmail.com", "password": "password1234",
        }, csrf=self.csrf_token)
        self.assertEqual(r.status_code, 400)

        # Breached password check (mocked HIBP k-anonymity response)
        with mock.patch.dict(os.environ, {"BREACHED_PW_CHECK": "true"}):
            import hashlib
            pw = "CorrectCobaltBridge!8822"
            suffix = hashlib.sha1(pw.encode()).hexdigest().upper()[5:]
            fake_resp = mock.MagicMock(status_code=200, text=f"{suffix}:17\n")
            with mock.patch("auth_backend.requests.get", return_value=fake_resp) as mock_get:
                ok, err = self.auth.validate_password(pw)
                self.assertFalse(ok)
                self.assertIn("breach", err.lower())
                # Verify only 5-char prefix was ever transmitted
                self.assertEqual(len(mock_get.call_args[0][0].rsplit("/", 1)[-1]), 5)

    def test_registration_verification_argon2id_and_duplicate_usernames(self):
        # Two different Gmail accounts may share the exact same username
        pw1 = "Cobalt-River-Piano-91!"
        pw2 = "Velvet-Mountain-Lantern-77!"
        r1 = self._post(self.session, "/api/auth/register", {
            "username": "Alex!", "gmail": "first.user+tag@Gmail.com", "password": pw1,
        }, csrf=self.csrf_token)
        r2 = self._post(self.session, "/api/auth/register", {
            "username": "Alex!", "gmail": "second.user@gmail.com", "password": pw2,
        }, csrf=self.csrf_token)
        self.assertEqual(r1.status_code, 202)
        self.assertEqual(r2.status_code, 202)
        self.assertEqual(r1.json()["message"], r2.json()["message"])
        self.assertEqual(len(self.sent_emails), 2)

        # Verify Argon2id hash stored, plaintext never stored
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute("SELECT username, gmail_canonical, password_hash, email_verified FROM users ORDER BY id").fetchall()
        conn.close()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][0], "Alex!")
        self.assertEqual(rows[1][0], "Alex!")
        self.assertEqual(rows[0][1], "firstuser@gmail.com")
        self.assertTrue(rows[0][2].startswith("$argon2id$"))
        self.assertNotIn(pw1, rows[0][2])
        self.assertEqual(rows[0][3], 0)

        # Unverified account cannot log in (generic error)
        r_login_unverified = self._post(self.session, "/api/auth/login", {
            "gmail": "firstuser@gmail.com", "password": pw1,
        }, csrf=self.csrf_token)
        self.assertEqual(r_login_unverified.status_code, 401)
        self.assertEqual(r_login_unverified.json()["error"], self.auth.MSG_LOGIN_GENERIC)

        # Verify email link works once, fails on reuse
        verify_tok = self._extract_token(self.sent_emails[0]["text"], "verify_token")
        r_ver = self._post(self.session, "/api/auth/verify-email", {"token": verify_tok}, csrf=self.csrf_token)
        self.assertEqual(r_ver.status_code, 200)
        r_ver_again = self._post(self.session, "/api/auth/verify-email", {"token": verify_tok}, csrf=self.csrf_token)
        self.assertEqual(r_ver_again.status_code, 400)

        # Wrong password returns exact same generic error
        r_bad_pw = self._post(self.session, "/api/auth/login", {
            "gmail": "firstuser@gmail.com", "password": "WrongPassword!123456",
        }, csrf=self.csrf_token)
        self.assertEqual(r_bad_pw.status_code, 401)
        self.assertEqual(r_bad_pw.json()["error"], r_login_unverified.json()["error"])

    def test_duplicate_gmail_does_not_modify_account_and_emails_owner(self):
        orig_pw = "Amber-Forest-Compass-55!"
        r1 = self._post(self.session, "/api/auth/register", {
            "username": "OriginalName", "gmail": "alice.smith@gmail.com", "password": orig_pw,
        }, csrf=self.csrf_token)
        self.assertEqual(r1.status_code, 202)
        verify_tok = self._extract_token(self.sent_emails[0]["text"], "verify_token")
        self._post(self.session, "/api/auth/verify-email", {"token": verify_tok}, csrf=self.csrf_token)

        conn = sqlite3.connect(self.db_path)
        before = conn.execute("SELECT id, username, gmail_canonical, password_hash, email_verified, updated_at FROM users").fetchall()
        conn.close()

        # Attempt duplicate signup using dots, uppercase, and +suffix
        r_dup = self._post(self.session, "/api/auth/register", {
            "username": "AttackerName",
            "gmail": "ALICE.S.MITH+promo@gmail.com",
            "password": "AttackerStrongPassword!999",
        }, csrf=self.csrf_token)
        self.assertEqual(r_dup.status_code, 202)
        self.assertEqual(r_dup.json()["message"], r1.json()["message"])

        # Existing DB row must be completely untouched
        conn = sqlite3.connect(self.db_path)
        after = conn.execute("SELECT id, username, gmail_canonical, password_hash, email_verified, updated_at FROM users").fetchall()
        conn.close()
        self.assertEqual(before, after)

        # SQLite UNIQUE constraint strictly rejects direct duplicate insert
        conn = sqlite3.connect(self.db_path)
        with self.assertRaises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO users (username, gmail_raw, gmail_canonical, password_hash, created_at, updated_at) "
                "VALUES ('Dup', 'alicesmith@gmail.com', 'alicesmith@gmail.com', 'hash', 1, 1)"
            )
        conn.close()

        # Owner received concise duplicate-signup notice with reset link (no login instructions)
        self.assertEqual(len(self.sent_emails), 2)
        notice = self.sent_emails[1]
        self.assertEqual(notice["category"], "duplicate_signup")
        self.assertEqual(notice["to"], "alice.smith@gmail.com")
        self.assertNotIn("?auth=login", notice["text"])
        self.assertIn("reset_token=", notice["text"])

    def test_login_cookies_csrf_logout_and_password_reset_revocation(self):
        pw = "Emerald-Harbor-Signal-83!"
        new_pw = "Silver-Canyon-Beacon-29!"
        self._post(self.session, "/api/auth/register", {
            "username": "Sam", "gmail": "sam.dev@gmail.com", "password": pw,
        }, csrf=self.csrf_token)
        verify_tok = self._extract_token(self.sent_emails[0]["text"], "verify_token")
        self._post(self.session, "/api/auth/verify-email", {"token": verify_tok}, csrf=self.csrf_token)

        # Missing CSRF rejected
        r_nocsrf = self._post(self.session, "/api/auth/login", {"gmail": "sam.dev@gmail.com", "password": pw}, csrf=None)
        self.assertEqual(r_nocsrf.status_code, 403)

        # Untrusted Origin rejected
        r_badorigin = self._post(
            self.session, "/api/auth/login", {"gmail": "sam.dev@gmail.com", "password": pw},
            csrf=self.csrf_token, origin="https://evil.example"
        )
        self.assertEqual(r_badorigin.status_code, 403)

        # Successful login returns HttpOnly, SameSite=Lax, Secure session cookie
        r_login = self._post(self.session, "/api/auth/login", {"gmail": "sam.dev@gmail.com", "password": pw}, csrf=self.csrf_token)
        self.assertEqual(r_login.status_code, 200)
        raw_cookies = r_login.raw.headers.getlist("Set-Cookie") if hasattr(r_login.raw.headers, "getlist") else [r_login.headers.get("Set-Cookie", "")]
        sess_cookie_hdr = next(c for c in raw_cookies if c.startswith("np_session="))
        self.assertIn("HttpOnly", sess_cookie_hdr)
        self.assertIn("SameSite=Lax", sess_cookie_hdr)
        self.assertIn("Secure", sess_cookie_hdr)

        # Attach cookies over http for subsequent API checks
        self._attach_cookie_even_over_http(r_login, self.session)
        authed_csrf = r_login.json()["csrf_token"]
        me = self.session.get(f"{self.base}/api/auth/me", timeout=5).json()
        self.assertTrue(me["authenticated"])
        self.assertEqual(me["user"]["username"], "Sam")
        self.assertNotIn("password_hash", me["user"])

        # Password reset flow invalidates existing session
        r_forgot = self._post(self.session, "/api/auth/forgot-password", {"gmail": "sam.dev@gmail.com"}, csrf=authed_csrf)
        self.assertEqual(r_forgot.status_code, 202)
        reset_tok = self._extract_token(self.sent_emails[-1]["text"], "reset_token")

        r_reset = self._post(self.session, "/api/auth/reset-password", {"token": reset_tok, "password": new_pw}, csrf=authed_csrf)
        self.assertEqual(r_reset.status_code, 200)
        self._attach_cookie_even_over_http(r_reset, self.session)

        # Old session must now be invalid (also verify raw old session token directly in DB!)
        self.assertIsNone(self.auth.get_session(r_login.headers.get("Set-Cookie", "").split("np_session=", 1)[-1].split(";", 1)[0]))
        me_after = self.session.get(f"{self.base}/api/auth/me", timeout=5).json()
        self.assertFalse(me_after["authenticated"])

        # Old password fails, new password succeeds
        fresh_csrf = me_after["csrf_token"]
        r_old_pw = self._post(self.session, "/api/auth/login", {"gmail": "sam.dev@gmail.com", "password": pw}, csrf=fresh_csrf)
        self.assertEqual(r_old_pw.status_code, 401, f"Expected 401, got {r_old_pw.status_code}: {r_old_pw.text}")
        r_login2 = self._post(self.session, "/api/auth/login", {"gmail": "sam.dev@gmail.com", "password": new_pw}, csrf=fresh_csrf)
        self.assertEqual(r_login2.status_code, 200)

        # Logout clears session in DB
        self._attach_cookie_even_over_http(r_login2, self.session)
        r_out = self._post(self.session, "/api/auth/logout", {}, csrf=r_login2.json()["csrf_token"])
        self.assertEqual(r_out.status_code, 200)
        self._attach_cookie_even_over_http(r_out, self.session)
        self.assertFalse(self.session.get(f"{self.base}/api/auth/me", timeout=5).json()["authenticated"])

    def test_expired_verify_token_and_rate_limit(self):
        pw = "Quartz-Meadow-Lantern-61!"
        self._post(self.session, "/api/auth/register", {
            "username": "Dana", "gmail": "dana@gmail.com", "password": pw,
        }, csrf=self.csrf_token)
        tok = self._extract_token(self.sent_emails[0]["text"], "verify_token")

        # Expire token directly
        conn = sqlite3.connect(self.db_path)
        conn.execute("UPDATE auth_tokens SET expires_at = ?", (int(time.time()) - 10,))
        conn.commit()
        conn.close()
        self.assertEqual(self._post(self.session, "/api/auth/verify-email", {"token": tok}, csrf=self.csrf_token).status_code, 400)

        # Hit login rate limit
        statuses = []
        for _ in range(10):
            r = self._post(self.session, "/api/auth/login", {"gmail": "dana@gmail.com", "password": "BadPassword!1234"}, csrf=self.csrf_token)
            statuses.append(r.status_code)
        self.assertIn(429, statuses)

    def test_existing_routes_still_work(self):
        r_home = requests.get(f"{self.base}/", timeout=5)
        self.assertEqual(r_home.status_code, 200)
        self.assertIn("News Pulse", r_home.text)
        self.assertIn('id="authDialog"', r_home.text)

        r_health = requests.get(f"{self.base}/api/health", timeout=5)
        self.assertEqual(r_health.status_code, 200)
        self.assertTrue(r_health.json().get("auth"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
