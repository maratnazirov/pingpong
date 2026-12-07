"""client.py: шлёт PING, ждёт PONG с тем же номером, в конце печатает сводку.

Код завершения: 0, если все ответы верные; 1, если были ошибки или
прерывание; 2, если не удалось запуститься.
"""
import argparse
import os
import signal
import sys
import time

import common
from channel import ChannelError, close_channel, open_channel, receive, send
from protocol import PING, PONG, ProtocolError, log_state, make_message, parse_message


class Stats:
    def __init__(self):
        self.sent = self.ok = self.timeouts = self.foreign = self.bad = 0
        self.times = []

    def summary(self):
        return (f"отправлено {self.sent}, верных ответов {self.ok}, "
                f"таймаутов {self.timeouts}, чужих номеров {self.foreign}, "
                f"прочих ошибок {self.bad}\n"
                f"  время ответа: {common.format_times(self.times)}")


def run(out, inp, role, stats):
    """out: куда пишем, inp: откуда читаем (в режиме --file это один канал)."""
    for number in range(1, common.REQUEST_COUNT + 1):
        line = make_message(number, PING)
        started = time.monotonic()
        send(out, line)
        stats.sent += 1
        log_state(role, 1, f"отправил {line!r}")

        reply = receive(inp, common.TIMEOUT)
        elapsed = time.monotonic() - started
        if reply is None:
            stats.timeouts += 1
            log_state(role, 2, f"таймаут: нет ответа на {number}")
            continue
        try:
            got, kind = parse_message(reply)
        except ProtocolError as e:
            stats.bad += 1
            log_state(role, 2, f"ошибка формата: {e}")
            continue
        if kind != PONG:
            stats.bad += 1
            log_state(role, 2, f"ошибка: вместо PONG пришёл {kind}")
        elif got != number:
            stats.foreign += 1
            log_state(role, 2, f"чужой номер: ждал {number}, получил {got}")
        else:
            stats.ok += 1
            stats.times.append(elapsed)
            log_state(role, 2, f"получил {reply!r} за {elapsed * 1000:.1f} мс")


def _interrupt(signum, frame):
    raise KeyboardInterrupt


def main(argv=None):
    parser = argparse.ArgumentParser(description="Клиент ping/pong")
    common.add_mode_arguments(parser)
    parser.add_argument("--name", type=common.client_name,
                        default=f"client{os.getpid()}", help="имя клиента")
    parser.add_argument("--keep", action="store_true",
                        help="не удалять свои файлы при завершении")
    args = parser.parse_args(argv)
    signal.signal(signal.SIGTERM, _interrupt)

    stats = Stats()
    channels = []
    own_paths = []
    lock = None
    role = f"client {args.name}"
    interrupted = failed = False
    try:
        try:
            if args.file:
                channels.append(open_channel(args.file))
                out = inp = channels[0]
            else:
                os.makedirs(args.dir, exist_ok=True)
                lock_file = common.lock_path(args.dir, args.name)
                lock = common.try_lock(lock_file)
                if lock is None:
                    print(f"клиент с именем {args.name!r} уже запущен", file=sys.stderr)
                    return 2
                req, resp = common.pair_paths(args.dir, args.name)
                for path in (req, resp):
                    common.remove_if_exists(path)
                own_paths = [req, resp]

                inp = open_channel(resp, skip_history=False)
                channels.append(inp)
                out = open_channel(req)
                channels.append(out)
        except (OSError, ChannelError) as e:
            print(f"не удалось открыть канал: {e}", file=sys.stderr)
            return 2

        try:
            run(out, inp, role, stats)
        except KeyboardInterrupt:
            interrupted = True
        except (OSError, ChannelError) as e:
            failed = True
            log_state(role, "ошибка", f"канал: {e}")
    finally:
        for channel in channels:
            close_channel(channel)
        if not args.keep:
            for path in own_paths:
                common.remove_if_exists(path)
        if lock is not None:
            common.release_lock(lock, common.lock_path(args.dir, args.name))

    print(f"=== сводка клиента {args.name} ===\n  {stats.summary()}", flush=True)
    success = stats.ok == common.REQUEST_COUNT and not (interrupted or failed)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
