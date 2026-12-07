"""tail.py: наблюдатель. Только читает обмен и печатает его.

    [12:00:01.234] alice → сервер: 1 PING
    [12:00:01.260] сервер → alice: 1 PONG

В файле времени нет: метка ставится, когда строка замечена (точность около
50 мс). У строк, записанных до запуска наблюдателя, пометка «история»:
их метка не говорит, когда они были отправлены.
"""
import argparse
import os
import sys
import time

import common
from channel import (POLL_INTERVAL, ChannelError, close_channel, open_channel,
                     receive)
from protocol import PING, PONG, ProtocolError, parse_message

RED, RESET = "\033[31;1m", "\033[0m"


def _open(path):
    return open_channel(path, skip_history=False, existing=True)


def read_lines(channel):
    lines = []
    while True:
        try:
            line = receive(channel, 0)
        except (OSError, ChannelError) as e:
            print(f"наблюдатель: чтение {channel.path}: {e}", file=sys.stderr)
            return lines
        if line is None:
            return lines
        lines.append(line)


def number_of(line):
    try:
        return parse_message(line).number
    except ProtocolError:
        return None


def merge(requests, replies):
    """Чередует две пачки по номерам: сначала PING, потом его PONG.

    Порядок строк внутри каждого файла не меняется.
    """
    result = []
    i = j = last = 0
    while i < len(requests) or j < len(replies):
        reply_is_due = False
        if j < len(replies):
            reply = number_of(replies[j])
            request = number_of(requests[i]) if i < len(requests) else None
            reply_is_due = (reply is None or reply <= last
                            or (request is not None and reply < request))
        if reply_is_due or i == len(requests):
            result.append((PONG, replies[j]))
            j += 1
        else:
            result.append((PING, requests[i]))
            last = number_of(requests[i]) or last
            i += 1
    return result


def show(name, line, expected, history, color):
    """expected: какой тип должен быть в этом направлении (None: любой)."""

    now = time.time()
    stamp = time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now * 1000) % 1000:03d}"

    error = None
    kind = None
    try:
        kind = parse_message(line).kind
        if expected and kind != expected:
            error = f"ожидался {expected}"
    except ProtocolError as e:
        error = type(e).__name__

    direction = expected or kind
    if direction == PING:
        route = f"{name} → сервер"
    elif direction == PONG:
        route = f"сервер → {name}"
    else:
        route = f"{name} ?"


    text = f"[{stamp}] {route}: {line if error is None else repr(line)}"
    if history:
        text += "  (история)"
    if error:
        text = f"!! {text}  <- ОШИБКА: {error}"
        if color:
            text = f"{RED}{text}{RESET}"
    print(text, flush=True)


class Pair:
    def __init__(self, req, resp):
        self.req, self.resp = req, resp

    def read(self):


        requests, replies = [], []
        for _ in range(10):
            new_replies = read_lines(self.resp)
            new_requests = read_lines(self.req)
            if not new_replies and not new_requests:
                break
            replies += new_replies
            requests += new_requests
        return merge(requests, replies)

    def alive(self):
        return common.same_file(self.req) and common.same_file(self.resp)

    def close(self):
        close_channel(self.req)
        close_channel(self.resp)


def scan_directory(directory, pairs, history, color):
    try:
        entries = sorted(os.listdir(directory))
    except FileNotFoundError:
        entries = []
    for name, pair in list(pairs.items()):
        alive = pair.alive()
        for kind, line in pair.read():
            show(name, line, kind, False, color)
        if not alive:
            pair.close()
            del pairs[name]
            print(f"--- {name}: файлы удалены или заменены ---", flush=True)
    for entry in entries:
        name, ext = os.path.splitext(entry)
        if ext != ".req" or name in pairs or not common.valid_name(name):
            continue
        req_path, resp_path = common.pair_paths(directory, name)
        opened = []
        try:
            opened.append(_open(req_path))
            opened.append(_open(resp_path))
        except (OSError, ChannelError):
            for channel in opened:
                close_channel(channel)
            continue
        pair = pairs[name] = Pair(*opened)
        for kind, line in pair.read():
            show(name, line, kind, history, color)


def watch_directory(directory, once, color):
    pairs = {}
    history = True
    try:
        while True:
            scan_directory(directory, pairs, history, color)
            history = False
            if once:
                return
            time.sleep(POLL_INTERVAL)
    finally:
        for pair in pairs.values():
            pair.close()


def watch_file(path, once, color):
    channel = None
    history = True
    try:
        while True:
            if channel is None:
                try:
                    channel = open_channel(path, skip_history=False, existing=True)
                except FileNotFoundError:
                    pass
            if channel is not None:
                replaced = not common.same_file(channel)
                for line in read_lines(channel):
                    show("клиент", line, None, history, color)
                if replaced:
                    close_channel(channel)
                    channel = None
            history = False
            if once:
                return
            time.sleep(POLL_INTERVAL)
    finally:
        if channel is not None:
            close_channel(channel)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Наблюдатель за обменом ping/pong")
    common.add_mode_arguments(parser)
    parser.add_argument("--once", action="store_true",
                        help="показать то, что уже есть, и выйти")
    args = parser.parse_args(argv)
    color = sys.stdout.isatty()
    try:
        if args.file:
            watch_file(args.file, args.once, color)
        else:
            watch_directory(args.dir, args.once, color)
    except KeyboardInterrupt:
        pass
    except (OSError, ChannelError) as e:
        print(f"наблюдатель: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
