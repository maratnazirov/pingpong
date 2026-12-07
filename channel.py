"""channel.py: файловый канал (один общий файл, дописывание в конец).

Контрактные функции: open_channel, send, receive, close_channel.
Модуль не импортирует protocol.py и ничего не знает про формат сообщений.

Что сделано сверх контракта (всё внутри, сигнатуры те же):
  * свои собственные строки receive не возвращает (оба процесса читают один
    файл, и без этого клиент прочитал бы свой же PING);
  * блокировки flock берутся с таймаутом (LOCK_NB + повтор), а не вечно;
  * неполная строка (без \\n) не отдаётся, пока не допишется;
  * усечение файла (кто-то очистил его) и подмена файла (rm + создание
    заново) определяются по размеру и inode, канал перестраивается;
  * если запись оборвалась, файл откатывается к прежнему размеру;
  * невалидный UTF-8 не роняет программу: символы заменяются на «\ufffd», и
    parse_message отвергнет такую строку как ProtocolError;
  * open_channel(..., existing=True) открывает только существующий файл:
    не создаёт его и не переключается на подменивший его новый (нужно
    серверу и наблюдателю в папочном режиме).
"""
import fcntl
import os
import time
from collections import deque
from contextlib import contextmanager

POLL_INTERVAL = 0.05
LOCK_TIMEOUT = 2.0
LOCK_RETRY = 0.005
MAX_LINE_BYTES = 256
_OWN_STARTS_CAP = 4096



class ChannelError(Exception):
    """Базовая ошибка файлового слоя."""


class ChannelClosedError(ChannelError):
    """Операция над закрытым каналом."""


class LockTimeoutError(ChannelError):
    """Не удалось взять блокировку за LOCK_TIMEOUT секунд."""



class Channel:
    """Дескриптор + позиция чтения + служебное состояние."""

    def __init__(self, fd, path, follow=True):
        self.fd = fd
        self.follow = follow
        self.path = path
        self.pos = 0
        self.pending = deque()
        self.own_starts = set()
        self.closed = False
        self.sent = 0
        self.received = 0
        self._ident = _identity(fd)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        close_channel(self)

    def __repr__(self):
        state = "closed" if self.closed else f"fd={self.fd} pos={self.pos}"
        return f"<Channel {self.path} {state} sent={self.sent} recv={self.received}>"


def _identity(fd):
    st = os.fstat(fd)
    return (st.st_dev, st.st_ino)


def _check_open(channel):
    if channel.closed:
        raise ChannelClosedError("канал закрыт")


@contextmanager
def _locked(fd, mode, timeout=LOCK_TIMEOUT):
    """flock с таймаутом; блокировка снимается сразу при выходе."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            fcntl.flock(fd, mode | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise LockTimeoutError(f"блокировка не взята за {timeout} с") from None
            time.sleep(LOCK_RETRY)
    try:
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)


def _open_fd(path, create=True):
    flags = os.O_RDWR | os.O_APPEND | os.O_CLOEXEC
    if create:
        flags |= os.O_CREAT
    return os.open(path, flags, 0o666)


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        n = os.write(fd, view)
        view = view[n:]


def _pread_all(fd, count, offset):
    chunks = []
    while count > 0:
        part = os.pread(fd, count, offset)
        if not part:
            break
        chunks.append(part)
        count -= len(part)
        offset += len(part)
    return b"".join(chunks)


def _refresh(channel):
    """Если файл по пути заменён (другой inode), переоткрываем его."""
    if not channel.follow:
        return
    try:
        st = os.stat(channel.path)
    except FileNotFoundError:
        return
    if (st.st_dev, st.st_ino) != channel._ident:
        try:
            new_fd = _open_fd(channel.path, create=False)
        except FileNotFoundError:
            return
        os.close(channel.fd)
        channel.fd = new_fd
        channel._ident = _identity(new_fd)
        channel.pos = 0
        channel.pending.clear()
        channel.own_starts.clear()



def open_channel(path, clear=False, skip_history=True, existing=False):
    """Открывает файл через os.open.

    clear=True (только сервер при старте) обнуляет файл под блокировкой.
    skip_history=True: позиция чтения ставится на конец файла, старые
    строки от прошлых запусков не читаются. Для обычного обмена различий нет.
    existing=True: если файла нет, будет FileNotFoundError; канал остаётся
    на открытом файле, даже если его удалили или заменили.
    """
    fd = _open_fd(path, create=not existing)
    channel = Channel(fd, path, follow=not existing)
    try:
        with _locked(fd, fcntl.LOCK_EX):
            if clear:
                os.ftruncate(fd, 0)
            channel.pos = os.fstat(fd).st_size if skip_history else 0
    except BaseException:
        os.close(fd)
        raise
    return channel


def send(channel, line):
    """Дописывает строку в конец файла под LOCK_EX."""
    _check_open(channel)
    if not isinstance(line, str):
        raise TypeError("line должна быть str")
    if "\n" in line or "\r" in line:
        raise ValueError("в строке не должно быть переводов строки")
    data = (line + "\n").encode("utf-8")
    if len(data) > MAX_LINE_BYTES:
        raise ValueError(f"строка длиннее {MAX_LINE_BYTES} байт")

    _refresh(channel)
    with _locked(channel.fd, fcntl.LOCK_EX):
        start = os.fstat(channel.fd).st_size
        try:
            _write_all(channel.fd, data)
        except BaseException:
            os.ftruncate(channel.fd, start)
            raise
        channel.own_starts.add(start)

        if len(channel.own_starts) > _OWN_STARTS_CAP:
            channel.own_starts.clear()
    channel.sent += 1


def _read_new(channel):
    """Один проход: читает новые байты под LOCK_SH, складывает чужие строки в pending."""
    with _locked(channel.fd, fcntl.LOCK_SH):
        size = os.fstat(channel.fd).st_size
        if size < channel.pos:
            channel.pos = 0
            channel.pending.clear()
            channel.own_starts.clear()
        if size == channel.pos:
            return
        data = _pread_all(channel.fd, size - channel.pos, channel.pos)

    last_nl = data.rfind(b"\n")
    if last_nl == -1:
        return
    offset = channel.pos
    for raw in data[: last_nl + 1].split(b"\n")[:-1]:
        start = offset
        offset += len(raw) + 1
        if start in channel.own_starts:
            channel.own_starts.discard(start)
            continue
        channel.pending.append(raw.decode("utf-8", errors="replace"))
    channel.pos = offset


def receive(channel, timeout):
    """Ждёт новую ЧУЖУЮ строку до timeout секунд.

    Возвращает строку без \\n (может быть пустой "") или None по таймауту.
    Поэтому проверять надо `is None`, а не `if not line`.
    timeout=0 один раз проверяет файл; timeout=None ждёт бесконечно.
    """
    _check_open(channel)
    deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
    while True:
        if not channel.pending:
            _refresh(channel)
            _read_new(channel)
        if channel.pending:
            channel.received += 1
            return channel.pending.popleft()
        if deadline is None:
            pause = POLL_INTERVAL
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            pause = min(POLL_INTERVAL, remaining)
        time.sleep(pause)


def close_channel(channel):
    """Закрывает дескриптор (повторный вызов безопасен)."""
    if channel.closed:
        return
    channel.closed = True
    channel.pending.clear()
    channel.own_starts.clear()
    os.close(channel.fd)
