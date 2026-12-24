"""Phase 2 tests: Personal dashboard profile viewing/editing, secure avatar upload
(JPG, PNG, WebP, max 2 MB, real magic-byte + Pillow validation, resize to 256x256 WebP,
EXIF stripping, safe random storage), replacement/removal cleanup, and strict
access control (401 unauthenticated, 403 cross-user & CSRF).

Runs against an isolated temporary SQLite DB and temporary avatar directory.
"""

import io
import os
import re
import sqlite3
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path

import requests
from PIL import Image

PROJECT_DIR = Path(__file__).resolve().parent.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))


def _make_image_bytes(fmt: str, size=(600, 400), color=(45, 110, 220), exif=False) -> bytes:
    mode = "RGBA" if fmt == "PNG" else "RGB"
    img = Image.new(mode, size, color)
    buf = io.BytesIO()
    if fmt == "JPEG" and exif:
        ex = img.getexif()
        ex[0x010F] = "SecretCameraMake"
        ex[0x0110] = "SecretModelX"
        img.save(buf, format=fmt, exif=ex.tobytes())
    else:
        img.save(buf, format=fmt)
    return buf.getvalue()


class TestDashboardPhase2(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmpdir = tempfile.TemporaryDirectory()
        cls.db_path = str(Path(cls._tmpdir.name) / "test_phase2.db")
        cls.avatar_dir = str(Path(cls._tmpdir.name) / "avatars")
        os.environ["DB_PATH"] = cls.db_path
        os.environ["AVATAR_DIR"] = cls.avatar_dir
        os.environ["EMAIL_MODE"] = "console"
        os.environ["COOKIE_SECURE"] = "false"
        os.environ["BREACHED_PW_CHECK"] = "false"
        os.environ["REQUIRE_EMAIL_VERIFICATION"] = "false"
        os.environ["MIN_PASSWORD_LENGTH"] = "12"

        import email_service
        import auth_backend
        import gateway

        cls.email_service = email_service
        cls.auth = auth_backend
        cls.gateway = gateway
        cls.auth.init_auth_db()

        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), cls.gateway.Gateway)
        cls.port = cls.server.server_address[1]
        cls.base = f"http://127.0.0.1:{cls.port}"
        os.environ["TRUSTED_ORIGINS"] = f"http://127.0.0.1:{cls.port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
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
        conn = sqlite3.connect(self.db_path)
        conn.execute("DELETE FROM auth_tokens")
        conn.execute("DELETE FROM sessions")
        conn.execute("DELETE FROM rate_limits")
        conn.execute("DELETE FROM users")
        conn.commit()
        conn.close()
        av_dir = Path(self.avatar_dir)
        if av_dir.exists():
            for f in av_dir.iterdir():
                if f.is_file():
                    f.unlink()

    def _register_and_login(self, username: str, gmail: str, password: str):
        sess = requests.Session()
        csrf = sess.get(f"{self.base}/api/auth/csrf", timeout=5).json()["csrf_token"]
        r_reg = sess.post(
            f"{self.base}/api/auth/register",
            json={"username": username, "gmail": gmail, "password": password},
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )
        self.assertEqual(r_reg.status_code, 200, r_reg.text)
        data = r_reg.json()
        return sess, data["csrf_token"], data["user"]

    def test_upload_jpg_png_webp_resize_strip_exif_replace_and_remove(self):
        sess, csrf, user = self._register_and_login("Maya", "maya.dash@gmail.com", "Cobalt-Horizon-Spark-84!")

        # Initially no avatar
        self.assertFalse(user["has_avatar"])
        self.assertIsNone(user["avatar_url"])
        self.assertEqual(sess.get(f"{self.base}/api/profile/avatar", timeout=5).status_code, 404)

        # 1. Upload JPEG with EXIF metadata & larger dimensions
        jpg_bytes = _make_image_bytes("JPEG", size=(640, 480), exif=True)
        r_jpg = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("my../../evil.jpg", jpg_bytes, "image/jpeg")},
            headers={"X-CSRF-Token": csrf},
            timeout=10,
        )
        self.assertEqual(r_jpg.status_code, 200, r_jpg.text)
        u1 = r_jpg.json()["user"]
        self.assertTrue(u1["has_avatar"])
        self.assertTrue(u1["avatar_url"].startswith("/api/profile/avatar"))

        # Check stored file is safely named hex .webp, resized to 256x256, EXIF stripped
        files_on_disk = list(Path(self.avatar_dir).iterdir())
        self.assertEqual(len(files_on_disk), 1)
        self.assertRegex(files_on_disk[0].name, r"^[a-f0-9]{32}\.webp$")
        first_filename = files_on_disk[0].name

        r_get = sess.get(f"{self.base}/api/profile/avatar", timeout=5)
        self.assertEqual(r_get.status_code, 200)
        self.assertEqual(r_get.headers.get("Content-Type"), "image/webp")
        self.assertEqual(r_get.headers.get("X-Content-Type-Options"), "nosniff")
        with Image.open(io.BytesIO(r_get.content)) as saved:
            self.assertEqual(saved.size, (256, 256))
            self.assertEqual(saved.format, "WEBP")
            self.assertEqual(len(saved.getexif()), 0)
            self.assertNotIn(b"SecretCameraMake", r_get.content)

        # 2. Replace with PNG -> old file must be removed
        png_bytes = _make_image_bytes("PNG", size=(500, 500), color=(20, 180, 120))
        r_png = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("portrait.png", png_bytes, "image/png")},
            headers={"X-CSRF-Token": csrf},
            timeout=10,
        )
        self.assertEqual(r_png.status_code, 200)
        files_after_png = list(Path(self.avatar_dir).iterdir())
        self.assertEqual(len(files_after_png), 1)
        self.assertNotEqual(files_after_png[0].name, first_filename)

        # 3. Replace with WebP
        webp_bytes = _make_image_bytes("WEBP", size=(300, 300), color=(180, 60, 210))
        r_webp = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("pic.webp", webp_bytes, "image/webp")},
            headers={"X-CSRF-Token": csrf},
            timeout=10,
        )
        self.assertEqual(r_webp.status_code, 200)
        self.assertEqual(len(list(Path(self.avatar_dir).iterdir())), 1)

        # 4. Remove avatar -> file deleted, DB cleared, GET returns 404
        r_del = sess.delete(f"{self.base}/api/profile/avatar", headers={"X-CSRF-Token": csrf}, timeout=5)
        self.assertEqual(r_del.status_code, 200)
        self.assertFalse(r_del.json()["user"]["has_avatar"])
        self.assertIsNone(r_del.json()["user"]["avatar_url"])
        self.assertEqual(len(list(Path(self.avatar_dir).iterdir())), 0)
        self.assertEqual(sess.get(f"{self.base}/api/profile/avatar", timeout=5).status_code, 404)

    def test_invalid_uploads_rejected(self):
        sess, csrf, _user = self._register_and_login("Liam", "liam.check@gmail.com", "Timber-Cloud-Anchor-39!")

        # Disguised HTML/SVG with fake .jpg filename and image/jpeg Content-Type
        fake_svg = b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>"
        r_fake = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("photo.jpg", fake_svg, "image/jpeg")},
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )
        self.assertEqual(r_fake.status_code, 400)

        # GIF disallowed
        gif_bytes = _make_image_bytes("GIF", size=(100, 100))
        r_gif = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("anim.gif", gif_bytes, "image/gif")},
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )
        self.assertEqual(r_gif.status_code, 400)

        # Corrupted JPEG magic header
        r_corrupt = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("bad.jpg", b"\xff\xd8\xff\xe0" + b"garbage" * 10, "image/jpeg")},
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )
        self.assertEqual(r_corrupt.status_code, 400)

        # Oversized (> 2 MB) rejected with 413
        too_big = b"\xff\xd8\xff\xe0" + b"x" * (2 * 1024 * 1024 + 100)
        r_big = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("huge.jpg", too_big, "image/jpeg")},
            headers={"X-CSRF-Token": csrf},
            timeout=10,
        )
        self.assertEqual(r_big.status_code, 413)

        # Empty file rejected
        r_empty = sess.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("empty.png", b"", "image/png")},
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )
        self.assertEqual(r_empty.status_code, 400)

        self.assertEqual(len(list(Path(self.avatar_dir).iterdir())), 0)

    def test_access_control_and_username_editing(self):
        # Unauthenticated calls all rejected with 401
        anon = requests.Session()
        self.assertEqual(anon.get(f"{self.base}/api/profile", timeout=5).status_code, 401)
        self.assertEqual(anon.get(f"{self.base}/api/profile/avatar", timeout=5).status_code, 401)
        self.assertEqual(anon.post(f"{self.base}/api/profile", json={"username": "Nope"}, timeout=5).status_code, 401)
        self.assertEqual(anon.post(f"{self.base}/api/profile/avatar", data=b"123", timeout=5).status_code, 401)
        self.assertEqual(anon.delete(f"{self.base}/api/profile/avatar", timeout=5).status_code, 401)

        sess_a, csrf_a, user_a = self._register_and_login("UserA", "usera.sec@gmail.com", "Orchard-Lantern-Stone-51!")
        sess_b, csrf_b, user_b = self._register_and_login("UserB", "userb.sec@gmail.com", "Granite-Harbor-Flame-73!")

        # User A uploads avatar
        png_a = _make_image_bytes("PNG", size=(200, 200), color=(255, 0, 0))
        r_up = sess_a.post(
            f"{self.base}/api/profile/avatar",
            files={"avatar": ("a.png", png_a, "image/png")},
            headers={"X-CSRF-Token": csrf_a},
            timeout=5,
        )
        self.assertEqual(r_up.status_code, 200)

        # User A can access own scoped routes
        self.assertEqual(sess_a.get(f"{self.base}/api/users/{user_a['id']}/profile", timeout=5).status_code, 200)
        self.assertEqual(sess_a.get(f"{self.base}/api/users/{user_a['id']}/avatar", timeout=5).status_code, 200)

        # User B is STRICTLY blocked (403) from viewing/editing/deleting User A's data
        self.assertEqual(sess_b.get(f"{self.base}/api/users/{user_a['id']}/profile", timeout=5).status_code, 403)
        self.assertEqual(sess_b.get(f"{self.base}/api/users/{user_a['id']}/avatar", timeout=5).status_code, 403)
        self.assertEqual(sess_b.get(f"{self.base}/api/profile?user_id={user_a['id']}", timeout=5).status_code, 403)
        self.assertEqual(sess_b.get(f"{self.base}/api/profile/avatar?user_id={user_a['id']}", timeout=5).status_code, 403)
        self.assertEqual(
            sess_b.post(
                f"{self.base}/api/profile",
                json={"user_id": user_a["id"], "username": "Hacked"},
                headers={"X-CSRF-Token": csrf_b},
                timeout=5,
            ).status_code,
            403,
        )
        self.assertEqual(
            sess_b.patch(
                f"{self.base}/api/users/{user_a['id']}/profile",
                json={"username": "Hacked"},
                headers={"X-CSRF-Token": csrf_b},
                timeout=5,
            ).status_code,
            403,
        )
        self.assertEqual(
            sess_b.post(
                f"{self.base}/api/profile/avatar",
                files={"avatar": ("b.png", png_a, "image/png")},
                data={"user_id": str(user_a["id"])},
                headers={"X-CSRF-Token": csrf_b},
                timeout=5,
            ).status_code,
            403,
        )
        self.assertEqual(
            sess_b.delete(
                f"{self.base}/api/users/{user_a['id']}/avatar",
                headers={"X-CSRF-Token": csrf_b},
                timeout=5,
            ).status_code,
            403,
        )

        # Missing CSRF rejected (403)
        self.assertEqual(sess_a.post(f"{self.base}/api/profile", json={"username": "NoCsrf"}, timeout=5).status_code, 403)
        self.assertEqual(sess_a.delete(f"{self.base}/api/profile/avatar", timeout=5).status_code, 403)

        # User A edits own username validly; invalid usernames rejected
        self.assertEqual(
            sess_a.post(f"{self.base}/api/profile", json={"username": "   "}, headers={"X-CSRF-Token": csrf_a}, timeout=5).status_code,
            400,
        )
        self.assertEqual(
            sess_a.post(f"{self.base}/api/profile", json={"username": "z" * 51}, headers={"X-CSRF-Token": csrf_a}, timeout=5).status_code,
            400,
        )
        r_upd = sess_a.post(
            f"{self.base}/api/profile",
            json={"username": "UserA Updated"},
            headers={"X-CSRF-Token": csrf_a},
            timeout=5,
        )
        self.assertEqual(r_upd.status_code, 200)
        self.assertEqual(r_upd.json()["user"]["username"], "UserA Updated")
        # Confirm User B's username untouched
        prof_b = sess_b.get(f"{self.base}/api/profile", timeout=5).json()["user"]
        self.assertEqual(prof_b["username"], "UserB")

    def test_update_password_in_dashboard(self):
        old_pw = "Amber-Ridge-Harbor-41!"
        new_pw = "Silver-Bridge-Forest-88!"
        sess1, csrf1, user = self._register_and_login("PwUser", "pw.user@gmail.com", old_pw)

        # Second active session for same user
        sess2 = requests.Session()
        c2 = sess2.get(f"{self.base}/api/auth/csrf", timeout=5).json()["csrf_token"]
        r_login2 = sess2.post(f"{self.base}/api/auth/login", json={"gmail": "pw.user@gmail.com", "password": old_pw}, headers={"X-CSRF-Token": c2}, timeout=5)
        self.assertEqual(r_login2.status_code, 200)

        # Unauthenticated / missing CSRF rejected
        anon = requests.Session()
        self.assertEqual(anon.post(f"{self.base}/api/profile/password", json={}, timeout=5).status_code, 401)
        self.assertEqual(sess1.post(f"{self.base}/api/profile/password", json={"current_password": old_pw, "new_password": new_pw}, timeout=5).status_code, 403)

        # Wrong current password rejected
        r_wrong = sess1.post(f"{self.base}/api/profile/password", json={"current_password": "WrongPassword!999", "new_password": new_pw}, headers={"X-CSRF-Token": csrf1}, timeout=5)
        self.assertEqual(r_wrong.status_code, 401)

        # Same or weak new password rejected
        self.assertEqual(sess1.post(f"{self.base}/api/profile/password", json={"current_password": old_pw, "new_password": old_pw}, headers={"X-CSRF-Token": csrf1}, timeout=5).status_code, 400)
        self.assertEqual(sess1.post(f"{self.base}/api/profile/password", json={"current_password": old_pw, "new_password": "short"}, headers={"X-CSRF-Token": csrf1}, timeout=5).status_code, 400)

        # Valid change succeeds, keeps sess1 active, invalidates sess2
        r_ok = sess1.post(
            f"{self.base}/api/profile/password",
            json={"current_password": old_pw, "new_password": new_pw},
            headers={"X-CSRF-Token": csrf1},
            timeout=5,
        )
        self.assertEqual(r_ok.status_code, 200, r_ok.text)
        self.assertTrue(sess1.get(f"{self.base}/api/auth/me", timeout=5).json()["authenticated"])
        self.assertFalse(sess2.get(f"{self.base}/api/auth/me", timeout=5).json()["authenticated"])

        # Cross-user attempt blocked
        self.assertEqual(
            sess1.post(
                f"{self.base}/api/profile/password",
                json={"user_id": user["id"] + 999, "current_password": new_pw, "new_password": "AnotherStrongPassword!12"},
                headers={"X-CSRF-Token": csrf1},
                timeout=5,
            ).status_code,
            403,
        )

        # Old password fails, new password succeeds on fresh login
        s3 = requests.Session()
        c3 = s3.get(f"{self.base}/api/auth/csrf", timeout=5).json()["csrf_token"]
        self.assertEqual(s3.post(f"{self.base}/api/auth/login", json={"gmail": "pw.user@gmail.com", "password": old_pw}, headers={"X-CSRF-Token": c3}, timeout=5).status_code, 401)
        self.assertEqual(s3.post(f"{self.base}/api/auth/login", json={"gmail": "pw.user@gmail.com", "password": new_pw}, headers={"X-CSRF-Token": c3}, timeout=5).status_code, 200)

    def test_dashboard_markup_served(self):
        r = requests.get(f"{self.base}/", timeout=5)
        self.assertEqual(r.status_code, 200)
        self.assertIn('id="tab-dashboard"', r.text)
        self.assertIn('id="dashAvatarInput"', r.text)
        self.assertIn('id="dashPasswordForm"', r.text)
        self.assertIn('id="dashLogoutBtn"', r.text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
