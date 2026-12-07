"""server.py: отвечает PONG на PING и печатает сводку по каждому клиенту.

Остановка: Ctrl+C или SIGTERM. Код завершения: 0 без ошибок; 1, если от
кого-то пришли неверные строки или не удалось ответить; 2, если не удалось
запуститься.
"""
import argparse
import os
import signal
import sys
import time

import common
from channel import (POLL_INTERVAL, ChannelError, close_channel, open_channel,
                     receive, send)
from protocol import PING, PONG, ProtocolError, log_state, make_message, parse_message

MAX_PER_ROUND = 100


class Stats:
    def __init__(self):
        self.requests = self.ok = self.foreign = self.bad = self.failed = 0
        self.times = []

    @property
    def errors(self):

        return self.bad + self.failed

    def summary(self):
        return (f"получено строк {self.requests}, верных ответов {self.ok}, "
                f"номеров не по порядку {self.foreign}, неверных строк {self.bad}, "
                f"не удалось ответить {self.failed}\n"
                f"  время обработки: {common.format_times(self.times)}")


class Session:
    def __init__(self, name, inp, out):
        self.name, self.inp, self.out = name, inp, out
        self.stats = Stats()
        self.last = 0

    def alive(self):
        return common.same_file(self.inp) and common.same_file(self.out)

    def close(self):
        close_channel(self.inp)
        if self.out is not self.inp:
            close_channel(self.out)


def handle(session, line):
    stats, role = session.stats, "server"
    noticed = time.monotonic()
    stats.requests += 1
    try:
        number, kind = parse_message(line)
    except ProtocolError as e:
        stats.bad += 1
        log_state(role, "ошибка", f"{session.name}: {e}")
        return
    if kind != PING:
        stats.bad += 1
        log_state(role, "ошибка", f"{session.name}: ждал PING, получил {kind}")
        return
    if number != session.last + 1:
        stats.foreign += 1
        log_state(role, "внимание", f"{session.name}: номер {number} после {session.last}")
    session.last = number
    try:
        send(session.out, make_message(number, PONG))
    except (OSError, ChannelError) as e:
        stats.failed += 1
        log_state(role, "ошибка", f"{session.name}: не удалось ответить: {e}")
        return
    stats.ok += 1
    stats.times.append(time.monotonic() - noticed)
    log_state(role, 2, f"{session.name}: {number} PING -> {number} PONG")


def serve_pending(session):
    """Обрабатывает накопившиеся строки. True, если что-то было."""
    for count in range(MAX_PER_ROUND):
        try:
            line = receive(session.inp, 0)
        except (OSError, ChannelError) as e:
            log_state("server", "ошибка", f"{session.name}: чтение: {e}")
            return False
        if line is None:
            return count > 0
        handle(session, line)
    return True


def print_summary(session):
    print(f"=== сводка сервера по клиенту {session.name} ===\n"
          f"  {session.stats.summary()}", flush=True)


def finish(session):
    while serve_pending(session):
        pass
    session.close()
    print_summary(session)


def clean_directory(directory):
    """Удаляет файлы прошлых запусков. Пары живых клиентов не трогает."""
    names = set()
    for entry in os.listdir(directory):
        name, ext = os.path.splitext(entry)
        if ext in (".req", ".resp", ".lock") and common.valid_name(name):
            names.add(name)
    for name in names:
        lock_file = common.lock_path(directory, name)
        lock = common.try_lock(lock_file)
        if lock is None:
            continue
        for path in common.pair_paths(directory, name):
            common.remove_if_exists(path)
        common.release_lock(lock, lock_file)


def discover(directory, sessions):
    """Подключает новые пары файлов."""
    for entry in sorted(os.listdir(directory)):
        name, ext = os.path.splitext(entry)
        if ext != ".req" or name in sessions or not common.valid_name(name):
            continue
        req, resp = common.pair_paths(directory, name)
        opened = []
        try:
            opened.append(open_channel(req, skip_history=False, existing=True))
            opened.append(open_channel(resp, existing=True))
        except (OSError, ChannelError):
            for channel in opened:
                close_channel(channel)
            continue
        session = Session(name, *opened)
        if not session.alive():
            session.close()
            continue
        sessions[name] = session
        log_state("server", 1, f"подключился клиент {name}")


def serve_directory(directory, stopped):
    """Возвращает общее число ошибок."""
    errors = 0
    sessions = {}
    try:
        while not stopped:
            for name, session in list(sessions.items()):
                if not session.alive():
                    log_state("server", 1, f"клиент {name} отключился")
                    session = sessions.pop(name)
                    n_errors = session.stats.errors
                    finish(session)
                    errors += n_errors
            discover(directory, sessions)
            busy = [serve_pending(s) for s in sessions.values()]
            if not any(busy):
                time.sleep(POLL_INTERVAL)
    finally:
        for session in sessions.values():
            finish(session)
            errors += session.stats.errors
    return errors


def serve_file(channel, stopped):
    session = Session("(общий файл)", channel, channel)
    try:
        while not stopped:
            try:
                line = receive(channel, POLL_INTERVAL)
            except (OSError, ChannelError) as e:
                log_state("server", "ошибка", f"чтение: {e}")
                time.sleep(POLL_INTERVAL)
                continue
            if line is not None:



                try:
                    _num, _kind = parse_message(line)
                    if _num == 1 and _kind == PING:
                        session.last = 0
                except ProtocolError:
                    pass
                handle(session, line)
    finally:
        print_summary(session)
    return session.stats.errors


def main(argv=None):
    parser = argparse.ArgumentParser(description="Сервер ping/pong")
    common.add_mode_arguments(parser)
    args = parser.parse_args(argv)

    stopped = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda signum, frame: stopped.append(signum))

    if args.file:
        try:
            channel = open_channel(args.file, clear=True)
        except (OSError, ChannelError) as e:
            print(f"не удалось открыть канал: {e}", file=sys.stderr)
            return 2
        log_state("server", 1, f"жду запросы в файле {args.file}")
        try:
            return 1 if serve_file(channel, stopped) else 0
        finally:
            close_channel(channel)

    lock_file = os.path.join(args.dir, common.SERVER_LOCK)
    try:
        os.makedirs(args.dir, exist_ok=True)
        lock = common.try_lock(lock_file)
        if lock is None:
            print(f"в папке {args.dir} уже работает сервер", file=sys.stderr)
            return 2
    except OSError as e:
        print(f"не удалось открыть папку: {e}", file=sys.stderr)
        return 2
    try:
        clean_directory(args.dir)
        log_state("server", 1, f"жду клиентов в папке {args.dir}")
        return 1 if serve_directory(args.dir, stopped) else 0
    finally:
        common.release_lock(lock, lock_file)


if __name__ == "__main__":
    sys.exit(main())
