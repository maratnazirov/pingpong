"""Тесты client.py, server.py и tail.py как отдельных процессов.

Всё во временных папках: настоящий /tmp/pingpong не затрагивается.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

from channel import close_channel, open_channel, receive, send
from tail import merge

HERE = os.path.dirname(os.path.abspath(__file__))
ENV = dict(os.environ, PYTHONIOENCODING="utf-8")


def start(script, *args):
    return subprocess.Popen(
        [sys.executable, os.path.join(HERE, script), *args],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", env=ENV)


class MultiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.processes = []
        self.addCleanup(self._kill_all)

    def _kill_all(self):
        for p in self.processes:
            if p.poll() is None:
                p.kill()
            p.communicate()

    def start(self, script, *args):
        process = start(script, *args)
        self.processes.append(process)
        return process

    def start_server(self, *args):
        server = self.start("server.py", *(args or ("--dir", self.tmp)))
        self.assertIn("жду", server.stdout.readline())
        return server

    def finish(self, process, timeout=20):
        out, _ = process.communicate(timeout=timeout)
        return process.returncode, out

    def stop(self, server):
        server.terminate()
        return self.finish(server)

    def wait_until(self, condition, timeout=5):
        deadline = time.monotonic() + timeout
        while not condition():
            self.assertLess(time.monotonic(), deadline, "не дождались")
            time.sleep(0.02)

    def test_two_clients_at_once(self):
        server = self.start_server()
        names = ("alice", "bob")
        clients = [self.start("client.py", "--dir", self.tmp, "--name", n)
                   for n in names]
        for client in clients:
            code, out = self.finish(client)
            self.assertEqual(code, 0, out)
            self.assertIn("отправлено 5, верных ответов 5, таймаутов 0", out)
        self.wait_until(lambda: os.listdir(self.tmp) == [".server.lock"])
        code, out = self.stop(server)
        self.assertEqual(code, 0, out)
        for name in names:
            self.assertEqual(out.count(f"сводка сервера по клиенту {name}"), 1, out)
        self.assertEqual(out.count("получено строк 5, верных ответов 5"), 2, out)
        self.assertEqual(os.listdir(self.tmp), [])

    def test_client_before_server(self):
        client = self.start("client.py", "--dir", self.tmp, "--name", "early")
        req = os.path.join(self.tmp, "early.req")
        self.wait_until(lambda: os.path.exists(req) and os.path.getsize(req) > 0)
        server = self.start_server()
        code, out = self.finish(client)
        self.assertEqual(code, 0, out)
        self.assertEqual(self.stop(server)[0], 0)

    def test_server_removes_stale_files(self):
        for name in ("old.req", "old.resp", "old.lock", "notes.txt"):
            with open(os.path.join(self.tmp, name), "w") as f:
                f.write("1 PING\n")
        server = self.start_server()
        self.assertEqual(sorted(os.listdir(self.tmp)), [".server.lock", "notes.txt"])
        self.assertEqual(self.stop(server)[0], 0)

    def test_second_server_is_rejected(self):
        server = self.start_server()
        self.assertEqual(self.finish(self.start("server.py", "--dir", self.tmp))[0], 2)
        self.assertEqual(self.stop(server)[0], 0)

    def test_duplicate_name_is_rejected(self):
        first = self.start("client.py", "--dir", self.tmp, "--name", "twin")
        self.wait_until(lambda: os.path.exists(os.path.join(self.tmp, "twin.req")))
        code, out = self.finish(self.start("client.py", "--dir", self.tmp,
                                           "--name", "twin"))
        self.assertEqual(code, 2, out)
        self.assertTrue(os.path.exists(os.path.join(self.tmp, "twin.req")))
        first.terminate()
        self.assertEqual(self.finish(first)[0], 1)
        self.assertEqual(os.listdir(self.tmp), [])

    def test_bad_name_is_rejected(self):
        code, out = self.finish(self.start("client.py", "--dir", self.tmp,
                                           "--name", "../x"))
        self.assertEqual(code, 2, out)

    def test_no_server_means_timeouts(self):
        code, out = self.finish(self.start("client.py", "--dir", self.tmp))
        self.assertEqual(code, 1, out)
        self.assertIn("отправлено 5, верных ответов 0, таймаутов 5", out)
        self.assertEqual(os.listdir(self.tmp), [])

    def test_foreign_number_and_bad_line(self):
        """Вместо сервера отвечает тест: чужой номер, мусор, не тот тип."""
        client = self.start("client.py", "--dir", self.tmp, "--name", "x")
        req = os.path.join(self.tmp, "x.req")
        self.wait_until(lambda: os.path.exists(req))
        inp = open_channel(req, skip_history=False, existing=True)
        out_ch = open_channel(os.path.join(self.tmp, "x.resp"), existing=True)
        self.addCleanup(close_channel, inp)
        self.addCleanup(close_channel, out_ch)
        for reply in ("99 PONG", "мусор", "3 PING", "4 PONG", "5 PONG"):
            self.assertIsNotNone(receive(inp, 5))
            send(out_ch, reply)
        code, out = self.finish(client)
        self.assertEqual(code, 1, out)
        self.assertIn("верных ответов 2, таймаутов 0, чужих номеров 1, "
                      "прочих ошибок 2", out)

    def test_server_counts_bad_lines(self):
        server = self.start_server()
        resp = open_channel(os.path.join(self.tmp, "raw.resp"))
        req = open_channel(os.path.join(self.tmp, "raw.req"))
        self.addCleanup(close_channel, resp)
        self.addCleanup(close_channel, req)
        send(req, "1 ping")
        send(req, "1 PING")
        self.assertEqual(receive(resp, 5), "1 PONG")
        code, out = self.stop(server)
        self.assertEqual(code, 1, out)
        self.assertIn("получено строк 2, верных ответов 1", out)
        self.assertIn("неверных строк 1", out)

    def test_shared_file_mode(self):
        path = os.path.join(self.tmp, "shared")
        server = self.start_server("--file", path)
        for _ in range(2):
            code, out = self.finish(self.start("client.py", "--file", path))
            self.assertEqual(code, 0, out)
        code, out = self.stop(server)
        self.assertEqual(code, 0, out)
        self.assertIn("получено строк 10, верных ответов 10, "
                      "номеров не по порядку 0", out)

    def test_tail_reads_history_and_changes_nothing(self):
        contents = {"a.req": "1 PING\n2 ping\n3 PING\n",
                    "a.resp": "1 PONG\n3 PONG\n"}
        for name, text in contents.items():
            with open(os.path.join(self.tmp, name), "w") as f:
                f.write(text)
        code, out = self.finish(self.start("tail.py", "--dir", self.tmp, "--once"))
        self.assertEqual(code, 0, out)
        lines = out.splitlines()
        expected = ["a → сервер: 1 PING", "сервер → a: 1 PONG",
                    "a → сервер: '2 ping'", "a → сервер: 3 PING",
                    "сервер → a: 3 PONG"]
        self.assertEqual(len(lines), len(expected), out)
        for line, part in zip(lines, expected):
            self.assertIn(part, line)
        self.assertEqual([l.startswith("!!") for l in lines],
                         [False, False, True, False, False])
        self.assertEqual(sorted(os.listdir(self.tmp)), sorted(contents))
        for name, text in contents.items():
            with open(os.path.join(self.tmp, name)) as f:
                self.assertEqual(f.read(), text)

    def test_tail_merge_across_batches(self):

        self.assertEqual(merge(["2 PING"], ["1 PONG"]),
                         [("PONG", "1 PONG"), ("PING", "2 PING")])

    def test_tail_live(self):
        tail = self.start("tail.py", "--dir", self.tmp)
        time.sleep(0.5)
        server = self.start_server()
        code, out = self.finish(self.start("client.py", "--dir", self.tmp,
                                           "--name", "live"))
        self.assertEqual(code, 0, out)
        time.sleep(0.5)
        self.stop(server)
        tail.terminate()
        _, out = self.finish(tail)
        expected = []
        for n in range(1, 6):
            expected += [f"live → сервер: {n} PING", f"сервер → live: {n} PONG"]
        shown = [l.split("] ", 1)[1].removesuffix("  (история)")
                 for l in out.splitlines() if l.startswith("[")]
        self.assertEqual(shown, expected, out)
        self.assertNotIn("!!", out)


if __name__ == "__main__":
    unittest.main()
