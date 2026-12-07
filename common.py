"""common.py: общее для client.py, server.py и tail.py.

Папочный режим: у каждого клиента своя пара файлов
    <папка>/<имя>.req    пишет клиент, читает сервер
    <папка>/<имя>.resp   пишет сервер, читает клиент
и файл <имя>.lock: пока клиент жив, он держит на нём flock.
"""
import argparse
import fcntl
import os
import re

DEFAULT_DIR = "/tmp/pingpong"
TIMEOUT = 2.0
REQUEST_COUNT = 5
SERVER_LOCK = ".server.lock"

_NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")


def valid_name(name):
    return _NAME_RE.fullmatch(name) is not None


def client_name(value):
    """Тип для argparse: имя не должно выводить за пределы папки."""
    if not valid_name(value):
        raise argparse.ArgumentTypeError("имя: 1-32 символа из A-Z a-z 0-9 _ -")
    return value


def add_mode_arguments(parser):
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dir", default=DEFAULT_DIR,
                      help=f"папочный режим (по умолчанию {DEFAULT_DIR})")
    mode.add_argument("--file", help="один общий файл (только один клиент)")


def pair_paths(directory, name):
    base = os.path.join(directory, name)
    return base + ".req", base + ".resp"


def lock_path(directory, name):
    return os.path.join(directory, name + ".lock")


def same_file(channel):
    """True, пока по пути канала лежит тот же файл, что открыт."""
    try:
        a, b = os.stat(channel.path), os.fstat(channel.fd)
    except FileNotFoundError:
        return False
    return (a.st_dev, a.st_ino) == (b.st_dev, b.st_ino)


def remove_if_exists(path):
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def try_lock(path):
    """Берёт эксклюзивный flock без ожидания. Возвращает fd или None."""
    for _ in range(16):
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o666)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            return None
        except BaseException:
            os.close(fd)
            raise

        try:
            if os.stat(path).st_ino == os.fstat(fd).st_ino:
                return fd
        except FileNotFoundError:
            pass
        os.close(fd)

    raise OSError(f"не удалось взять блокировку {path}: слишком много гонок")


def release_lock(fd, path):
    """Удаляет lock-файл, пока блокировка ещё наша, потом закрывает его."""
    remove_if_exists(path)
    os.close(fd)


def format_times(seconds):
    if not seconds:
        return "нет данных"
    ms = sorted(t * 1000 for t in seconds)
    n = len(ms)
    median = ms[n // 2] if n % 2 else (ms[n // 2 - 1] + ms[n // 2]) / 2
    p95 = ms[int(n * 0.95)]
    return (f"мин {ms[0]:.1f} мс, медиана {median:.1f} мс, "
            f"среднее {sum(ms) / n:.1f} мс, p95 {p95:.1f} мс, макс {ms[-1]:.1f} мс")
