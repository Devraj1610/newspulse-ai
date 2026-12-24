"""Phase 3 tests: Smart notification preferences persistence, validation,
access control, sender enforcement (topics, priority, email/in-app toggles),
quiet hours across real IANA time zones (overnight & same-day), and
daily/weekly digest batching.
"""

import datetime
import os
import re
import sqlite3
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

PROJECT_DIR = Path(__file__).resolve().parent.parent
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))


def _ts(year, month, day, hour, minute, tz_name):
    return int(datetime.datetime(year, month, day, hour, minute, tzinfo=ZoneInfo(tz_name)).timestamp())


class TestNotificationsPhase3(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._tmpdir = tempfile.TemporaryDirectory()
        cls.db_path = str(Path(cls._tmpdir.name) / "test_phase3.db")
        cls.avatar_dir = str(Path(cls._tmpdir.name) / "avatars")
        os.environ["DB_PATH"] = cls.db_path
        os.environ["AVATAR_DIR"] = cls.avatar_dir
        os.environ["EMAIL_MODE"] = "console"
        os.environ["COOKIE_SECURE"] = "false"
        os.environ["BREACHED_PW_CHECK"] = "false"
        os.environ["REQUIRE_EMAIL_VERIFICATION"] = "false"

        import email_service
        import auth_backend
        import notifications_service
        import gateway

        cls.email_service = email_service
        cls.auth = auth_backend
        cls.notif = notifications_service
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
        conn.execute("DELETE FROM notifications")
        conn.execute("DELETE FROM user_notification_prefs")
        conn.execute("DELETE FROM auth_tokens")
        conn.execute("DELETE FROM sessions")
        conn.execute("DELETE FROM rate_limits")
        conn.execute("DELETE FROM users")
        conn.commit()
        conn.close()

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
        self.sent_emails.clear()
        return sess, r_reg.json()["csrf_token"], r_reg.json()["user"]

    def test_preferences_crud_validation_and_access_control(self):
        anon = requests.Session()
        self.assertEqual(anon.get(f"{self.base}/api/notifications/preferences", timeout=5).status_code, 401)
        self.assertEqual(anon.post(f"{self.base}/api/notifications/preferences", json={}, timeout=5).status_code, 401)
        self.assertEqual(anon.get(f"{self.base}/api/notifications", timeout=5).status_code, 401)

        sess_a, csrf_a, user_a = self._register_and_login("Nora", "nora.prefs@gmail.com", "Cedar-Signal-Bridge-42!")
        sess_b, csrf_b, _user_b = self._register_and_login("Otto", "otto.prefs@gmail.com", "Maple-Lantern-River-53!")

        # Default preferences returned
        r_def = sess_a.get(f"{self.base}/api/notifications/preferences", timeout=5)
        self.assertEqual(r_def.status_code, 200)
        self.assertTrue(r_def.json()["preferences"]["email_enabled"])
        self.assertEqual(r_def.json()["preferences"]["frequency"], "instant")

        # Invalid inputs rejected (400)
        bad_payloads = [
            {"frequency": "hourly"},
            {"priority": "urgent"},
            {"topics": ["invalid_topic"]},
            {"quiet_start": "25:00"},
            {"quiet_end": "7:5"},
            {"timezone": "Mars/Olympus_Mons"},
            {"email_enabled": "yes"},
        ]
        for bad in bad_payloads:
            r = sess_a.post(
                f"{self.base}/api/notifications/preferences",
                json=bad,
                headers={"X-CSRF-Token": csrf_a},
                timeout=5,
            )
            self.assertEqual(r.status_code, 400, f"Expected 400 for {bad}, got {r.status_code}: {r.text}")

        # Missing CSRF rejected (403)
        self.assertEqual(
            sess_a.post(f"{self.base}/api/notifications/preferences", json={"frequency": "daily"}, timeout=5).status_code,
            403,
        )

        # Cross-user access rejected (403)
        self.assertEqual(sess_b.get(f"{self.base}/api/notifications/preferences?user_id={user_a['id']}", timeout=5).status_code, 403)
        self.assertEqual(sess_b.get(f"{self.base}/api/notifications?user_id={user_a['id']}", timeout=5).status_code, 403)
        self.assertEqual(
            sess_b.post(
                f"{self.base}/api/notifications/preferences",
                json={"user_id": user_a["id"], "frequency": "weekly"},
                headers={"X-CSRF-Token": csrf_b},
                timeout=5,
            ).status_code,
            403,
        )

        # Save valid preferences
        prefs = {
            "email_enabled": True,
            "in_app_enabled": True,
            "topics": ["ai", "security"],
            "frequency": "daily",
            "priority": "important",
            "quiet_enabled": True,
            "quiet_start": "22:30",
            "quiet_end": "07:15",
            "timezone": "Asia/Kolkata",
        }
        r_save = sess_a.put(
            f"{self.base}/api/notifications/preferences",
            json=prefs,
            headers={"X-CSRF-Token": csrf_a},
            timeout=5,
        )
        self.assertEqual(r_save.status_code, 200, r_save.text)
        saved = sess_a.get(f"{self.base}/api/notifications/preferences", timeout=5).json()["preferences"]
        for k, v in prefs.items():
            self.assertEqual(saved[k], v)

    def test_sender_enforces_topics_priority_channels_and_bot_event_hook(self):
        sess_a, csrf_a, user_a = self._register_and_login("Priya", "priya.alerts@gmail.com", "Breeze-Harbor-Copper-88!")
        sess_b, csrf_b, _user_b = self._register_and_login("Quinn", "quinn.alerts@gmail.com", "Breeze-Harbor-Quartz-99!")

        # Priya: AI only, important only, in-app ONLY (email OFF)
        sess_a.post(
            f"{self.base}/api/notifications/preferences",
            json={
                "email_enabled": False,
                "in_app_enabled": True,
                "topics": ["ai"],
                "frequency": "instant",
                "priority": "important",
                "quiet_enabled": False,
                "quiet_start": "22:00",
                "quiet_end": "07:00",
                "timezone": "UTC",
            },
            headers={"X-CSRF-Token": csrf_a},
            timeout=5,
        )
        # Quinn: Crypto only, all priorities, email ONLY (in-app OFF)
        sess_b.post(
            f"{self.base}/api/notifications/preferences",
            json={
                "email_enabled": True,
                "in_app_enabled": False,
                "topics": ["crypto"],
                "frequency": "instant",
                "priority": "all",
                "quiet_enabled": False,
                "quiet_start": "22:00",
                "quiet_end": "07:00",
                "timezone": "UTC",
            },
            headers={"X-CSRF-Token": csrf_b},
            timeout=5,
        )

        # Normal AI event -> skipped by Priya (not important) and Quinn (wrong topic)
        s1 = self.notif.dispatch_event({"title": "Minor AI library tweak", "body": "New helper released", "topics": ["ai"], "priority": "normal", "event_key": "ev1"})
        self.assertEqual(s1["matched"], 0)
        self.assertEqual(len(self.sent_emails), 0)

        # Important AI event -> delivered in-app to Priya, NO email to Priya
        s2 = self.notif.dispatch_event({"title": "Breaking AI benchmark surge", "body": "Major model release", "topics": ["ai"], "priority": "important", "event_key": "ev2"})
        self.assertEqual(s2["delivered_in_app"], 1)
        self.assertEqual(s2["delivered_email"], 0)
        self.assertEqual(len(self.sent_emails), 0)

        # Duplicate event_key -> ignored
        s2_dup = self.notif.dispatch_event({"title": "Breaking AI benchmark surge", "body": "Major model release", "topics": ["ai"], "priority": "important", "event_key": "ev2"})
        self.assertEqual(s2_dup["delivered_in_app"], 0)

        # Crypto event via real gateway /api/bot-event -> emailed to Quinn, NOT in Quinn's in-app inbox
        r_bot = requests.post(
            f"{self.base}/api/bot-event",
            json={"flow": "Crypto Alert", "reply": "CRYPTO ALERT: Bitcoin (BTC) is UP +3.40% in 24h."},
            timeout=5,
        )
        self.assertEqual(r_bot.status_code, 200)
        self.assertEqual(len(self.sent_emails), 1)
        self.assertEqual(self.sent_emails[0]["to"], "quinn.alerts@gmail.com")
        self.assertEqual(sess_b.get(f"{self.base}/api/notifications", timeout=5).json()["notifications"], [])

        # Inbox isolation & mark-read
        inbox_a = sess_a.get(f"{self.base}/api/notifications", timeout=5).json()
        self.assertEqual(inbox_a["unread_count"], 1)
        self.assertEqual(len(inbox_a["notifications"]), 1)
        r_read = sess_a.post(f"{self.base}/api/notifications/read", json={}, headers={"X-CSRF-Token": csrf_a}, timeout=5)
        self.assertEqual(r_read.status_code, 200)
        self.assertEqual(sess_a.get(f"{self.base}/api/notifications", timeout=5).json()["unread_count"], 0)

    def test_quiet_hours_overnight_and_same_day_with_timezones(self):
        sess, csrf, _user = self._register_and_login("Ravi", "ravi.quiet@gmail.com", "Summit-Forest-Arrow-72!")
        sess.post(
            f"{self.base}/api/notifications/preferences",
            json={
                "email_enabled": True,
                "in_app_enabled": True,
                "topics": ["security"],
                "frequency": "instant",
                "priority": "all",
                "quiet_enabled": True,
                "quiet_start": "22:00",
                "quiet_end": "07:00",
                "timezone": "Asia/Kolkata",
            },
            headers={"X-CSRF-Token": csrf},
            timeout=5,
        )

        # 23:30 IST -> inside overnight quiet hours (deferred!)
        t_night = _ts(2026, 12, 23, 23, 30, "Asia/Kolkata")
        t_early = _ts(2026, 12, 24, 6, 45, "Asia/Kolkata")
        t_morning = _ts(2026, 12, 24, 7, 15, "Asia/Kolkata")

        st = self.notif.dispatch_event(
            {"title": "Critical CVE patch", "body": "Update immediately", "topics": ["security"], "priority": "important", "event_key": "q1"},
            now_ts=t_night,
        )
        self.assertEqual(st["delivered_email"], 0)
        self.assertEqual(st["delivered_in_app"], 0)
        self.assertEqual(st["queued"], 1)
        self.assertEqual(len(self.sent_emails), 0)

        # Still inside quiet hours at 06:45 IST -> must NOT flush
        f1 = self.notif.flush_due_notifications(now_ts=t_early)
        self.assertEqual(f1["instant_flushed"], 0)
        self.assertEqual(len(self.sent_emails), 0)

        # Past quiet hours at 07:15 IST -> flushes email + in-app!
        f2 = self.notif.flush_due_notifications(now_ts=t_morning)
        self.assertEqual(f2["instant_flushed"], 1)
        self.assertEqual(f2["in_app_flushed"], 1)
        self.assertEqual(len(self.sent_emails), 1)
        self.assertEqual(len(sess.get(f"{self.base}/api/notifications", timeout=5).json()["notifications"]), 1)

        # Direct unit check for same-day quiet hours in America/New_York
        same_day = {"quiet_enabled": True, "quiet_start": "13:00", "quiet_end": "15:00", "timezone": "America/New_York"}
        self.assertTrue(self.notif.is_in_quiet_hours(same_day, _ts(2026, 7, 1, 14, 0, "America/New_York")))
        self.assertFalse(self.notif.is_in_quiet_hours(same_day, _ts(2026, 7, 1, 15, 0, "America/New_York")))

    def test_daily_and_weekly_digests(self):
        sess_d, csrf_d, _ud = self._register_and_login("DailyUser", "daily.digest@gmail.com", "Lantern-Ridge-Cedar-19!")
        sess_w, csrf_w, _uw = self._register_and_login("WeeklyUser", "weekly.digest@gmail.com", "Lantern-Ridge-Pine-29!")

        sess_d.post(
            f"{self.base}/api/notifications/preferences",
            json={
                "email_enabled": True, "in_app_enabled": True, "topics": ["startups"],
                "frequency": "daily", "priority": "all",
                "quiet_enabled": False, "quiet_start": "22:00", "quiet_end": "07:00", "timezone": "UTC",
            },
            headers={"X-CSRF-Token": csrf_d}, timeout=5,
        )
        sess_w.post(
            f"{self.base}/api/notifications/preferences",
            json={
                "email_enabled": True, "in_app_enabled": True, "topics": ["startups"],
                "frequency": "weekly", "priority": "all",
                "quiet_enabled": False, "quiet_start": "22:00", "quiet_end": "07:00", "timezone": "UTC",
            },
            headers={"X-CSRF-Token": csrf_w}, timeout=5,
        )

        t0 = _ts(2026, 12, 1, 10, 0, "UTC")
        self.notif.dispatch_event({"title": "Startup Alpha raises $10M", "body": "Seed round", "topics": ["startups"], "event_key": "d1"}, now_ts=t0)
        self.notif.dispatch_event({"title": "Startup Beta launches", "body": "Public beta", "topics": ["startups"], "event_key": "d2"}, now_ts=t0 + 3600)

        # No instant emails sent for digest users
        self.assertEqual(len(self.sent_emails), 0)

        # After 2 hours -> neither daily nor weekly digest due yet
        f_early = self.notif.flush_due_notifications(now_ts=t0 + 7200)
        self.assertEqual(f_early["digests_sent"], 0)

        # After 25 hours -> ONLY daily digest sent with BOTH items batched in 1 email
        f_day = self.notif.flush_due_notifications(now_ts=t0 + 25 * 3600)
        self.assertEqual(f_day["digests_sent"], 1)
        self.assertEqual(len(self.sent_emails), 1)
        self.assertEqual(self.sent_emails[0]["category"], "notification_digest_daily")
        self.assertEqual(self.sent_emails[0]["to"], "daily.digest@gmail.com")
        self.assertIn("Startup Alpha raises $10M", self.sent_emails[0]["text"])
        self.assertIn("Startup Beta launches", self.sent_emails[0]["text"])

        # After 2 days -> weekly digest still NOT due
        f_two_days = self.notif.flush_due_notifications(now_ts=t0 + 2 * 86400)
        self.assertEqual(f_two_days["digests_sent"], 0)

        # After 7 days + 1 min -> weekly digest sent with BOTH items
        f_week = self.notif.flush_due_notifications(now_ts=t0 + 7 * 86400 + 60)
        self.assertEqual(f_week["digests_sent"], 1)
        self.assertEqual(len(self.sent_emails), 2)
        self.assertEqual(self.sent_emails[1]["category"], "notification_digest_weekly")
        self.assertEqual(self.sent_emails[1]["to"], "weekly.digest@gmail.com")
        self.assertIn("Startup Alpha raises $10M", self.sent_emails[1]["text"])
        self.assertIn("Startup Beta launches", self.sent_emails[1]["text"])

    def test_notifications_ui_markup_present(self):
        html = requests.get(f"{self.base}/", timeout=5).text
        for element_id in (
            'id="dashNotifForm"',
            'id="notifTopicsGrid"',
        ):
            self.assertIn(element_id, html)
        for removed_id in (
            'id="notifEmailToggle"',
            'id="notifInAppToggle"',
            'id="notifFrequency"',
            'id="notifPriority"',
            'id="notifQuietToggle"',
            'id="notifQuietStart"',
            'id="notifQuietEnd"',
            'id="notifTimezone"',
            'id="dashInboxList"',
            'id="dashMarkReadBtn"',
        ):
            self.assertNotIn(removed_id, html)


if __name__ == "__main__":
    unittest.main(verbosity=2)
