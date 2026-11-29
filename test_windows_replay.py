import os
import tempfile
import unittest
from pathlib import Path
from windows_replay import replace_with_retry, _DELAYS


def winerror(code):
    exc = PermissionError('injected Windows replacement error')
    exc.winerror = code
    return exc


class ReplacementTest(unittest.TestCase):
    def test_transient_preserves_destination_until_success(self):
        with tempfile.TemporaryDirectory() as d:
            src, dst = Path(d)/'new', Path(d)/'old'
            src.write_bytes(b'new'); dst.write_bytes(b'old')
            calls, delays = [], []
            def replace(a, b):
                calls.append(1)
                self.assertEqual(dst.read_bytes(), b'old')
                if len(calls) <= 3:
                    raise winerror((5,32,33)[len(calls)-1])
                os.replace(a,b)
            replace_with_retry(src,dst,replace=replace,sleep=delays.append)
            self.assertEqual(delays,list(_DELAYS[:3]))
            self.assertEqual(dst.read_bytes(),b'new')
            self.assertFalse(src.exists())

    def test_permanent_error_propagates(self):
        delays=[]
        def replace(a,b): raise winerror(5)
        with self.assertRaises(PermissionError):
            replace_with_retry('a','b',replace=replace,sleep=delays.append)
        self.assertEqual(delays,list(_DELAYS))

    def test_unrelated_error_propagates_immediately(self):
        delays=[]
        def replace(a,b): raise winerror(87)
        with self.assertRaises(PermissionError):
            replace_with_retry('a','b',replace=replace,sleep=delays.append)
        self.assertEqual(delays,[])

if __name__=='__main__': unittest.main()
