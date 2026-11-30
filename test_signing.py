import base64
import hashlib
import hmac
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import receiver
from signing import decode_secret, signature, verified


class SigningTests(unittest.TestCase):
    key = bytes(range(32))
    body = b'{"supplier": "S-104"}'

    def headers(self, timestamp):
        stamp = str(timestamp)
        return {"Webhook-Id": "evt_1", "Webhook-Timestamp": stamp,
                "Webhook-Signature": signature(self.key, "evt_1", stamp, self.body)}

    def test_wire_format_and_time_window(self):
        headers = self.headers(1000)
        expected = hmac.new(self.key, b'evt_1.1000.{"supplier": "S-104"}', hashlib.sha256)
        self.assertEqual(headers["Webhook-Signature"], "v1," + base64.b64encode(expected.digest()).decode())
        for now in (700, 1000, 1300):
            self.assertTrue(verified(self.key, headers, self.body, now=now))
        for now in (699, 1301):
            self.assertFalse(verified(self.key, headers, self.body, now=now))

    def test_receiver_rejects_before_processing(self):
        now = int(time.time())
        valid = self.headers(now)
        with receiver([204], signing_key=self.key) as (url, received):
            for headers, body in [
                ({}, self.body), (valid, self.body + b" "),
                (valid | {"Webhook-Id": "evt_2"}, self.body),
                (valid | {"Webhook-Timestamp": str(now + 1)}, self.body),
                (self.headers(now - 301), self.body),
            ]:
                with self.assertRaises(HTTPError) as rejected:
                    urlopen(Request(url, data=body, headers=headers), timeout=3)
                self.assertEqual(rejected.exception.code, 401)
                rejected.exception.close()
            self.assertEqual(received, [])
            with urlopen(Request(url, data=self.body, headers=valid), timeout=3) as response:
                self.assertEqual(response.status, 204)
            self.assertEqual(received, [("evt_1", {"supplier": "S-104"})])

    def test_secret_configuration(self):
        self.assertEqual(decode_secret(base64.b64encode(self.key)), self.key)
        for invalid in ("", "invalid!", "c2hvcnQ="):
            with self.assertRaises(ValueError):
                decode_secret(invalid)
