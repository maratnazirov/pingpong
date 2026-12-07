"""Тесты channel.py. Каждый тест работает в своей временной папке."""
import multiprocessing
import os
import shutil
import tempfile
import time
import unittest

from channel import (ChannelClosedError, close_channel, open_channel, receive,
                     send)

EXCHANGES = 200


def _responder(path, ready):
    channel = open_channel(path)
    ready.set()
    try:
        for i in range(EXCHANGES):
            line = receive(channel, 5)
            if line != f"q{i}":
                raise SystemExit(f"обмен {i}: получено {line!r}")
            send(channel, f"a{i}")
    finally:
        close_channel(channel)


class ChannelTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.path = os.path.join(self.tmp, "channel")

    def open(self, **kwargs):
        channel = open_channel(self.path, **kwargs)
        self.addCleanup(close_channel, channel)
        return channel

    def test_own_lines_are_not_read(self):
        a, b = self.open(), self.open()
        send(a, "от a")
        self.assertIsNone(receive(a, 0))
        send(b, "от b")
        self.assertEqual(receive(a, 0), "от b")
        self.assertEqual(receive(b, 0), "от a")
        self.assertIsNone(receive(b, 0))

    def test_timeout_duration(self):
        channel = self.open()
        for timeout in (0.12, 0.5):
            with self.subTest(timeout=timeout):
                start = time.monotonic()
                self.assertIsNone(receive(channel, timeout))
                elapsed = time.monotonic() - start
                self.assertGreaterEqual(elapsed, timeout)

                self.assertLess(elapsed, timeout + 0.2)

    def test_partial_line_is_held_back(self):
        channel = self.open()
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND)
        self.addCleanup(os.close, fd)
        os.write(fd, b"1 PI")
        self.assertIsNone(receive(channel, 0.15))
        os.write(fd, b"NG\n")
        self.assertEqual(receive(channel, 0.15), "1 PING")

    def test_closed_channel(self):
        channel = self.open()
        close_channel(channel)
        close_channel(channel)
        with self.assertRaises(ChannelClosedError):
            send(channel, "x")
        with self.assertRaises(ChannelClosedError):
            receive(channel, 0)

    def test_existing_does_not_create(self):
        with self.assertRaises(FileNotFoundError):
            open_channel(self.path, existing=True)
        self.assertFalse(os.path.exists(self.path))

    def test_existing_stays_on_old_file(self):
        writer = self.open()
        reader = self.open(skip_history=False, existing=True)
        send(writer, "старая")
        os.unlink(self.path)
        other = self.open()
        send(other, "новая")
        self.assertEqual(receive(reader, 0), "старая")
        self.assertIsNone(receive(reader, 0))

    def test_two_processes_200_exchanges(self):
        channel = self.open()
        ctx = multiprocessing.get_context("spawn")
        ready = ctx.Event()
        process = ctx.Process(target=_responder, args=(self.path, ready))
        process.start()
        try:
            self.assertTrue(ready.wait(10), "второй процесс не запустился")
            for i in range(EXCHANGES):
                send(channel, f"q{i}")
                self.assertEqual(receive(channel, 5), f"a{i}")
            process.join(10)
            self.assertEqual(process.exitcode, 0)
        finally:
            if process.is_alive():
                process.kill()
                process.join()


if __name__ == "__main__":
    unittest.main()
