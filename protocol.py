"""protocol.py: формат сообщений ping/pong и логирование состояний.

Контрактные функции: make_message, parse_message, log_state, ProtocolError.
Всё остальное (подклассы ошибок, Message, CRC) добавлено поверх и ничего
не ломает: подклассы ловятся через `except ProtocolError`, Message
распаковывается как обычная пара (номер, тип).

Формат строки:   <номер> <тип>             например "1 PING"
Формат с CRC:    <номер> <тип> <crc32 hex> например "1 PING 3f1c2a9b" (опционально)
"""
import os
import re
import threading
import time
import zlib
from typing import NamedTuple, Union

PING = "PING"
PONG = "PONG"
KINDS = (PING, PONG)

MAX_NUMBER = 10**9
MAX_LINE_LEN = 64



class ProtocolError(Exception):
    """Любая ошибка формата. Клиент и сервер ловят именно её."""

    def __init__(self, message, line=None):
        super().__init__(message)
        self.line = line


class EmptyLineError(ProtocolError):
    """Пустая строка или только пробелы."""


class FormatError(ProtocolError):
    """Строка не подходит под шаблон «<номер> <тип>»."""


class NumberError(ProtocolError):
    """Номер вне диапазона 1..MAX_NUMBER или с ведущими нулями."""


class KindError(ProtocolError):
    """Тип сообщения не PING и не PONG."""


class ChecksumError(ProtocolError):
    """CRC не совпал: строка повреждена."""


class Message(NamedTuple):
    number: int
    kind: str




_LINE_RE = re.compile(r"([0-9]+) ([A-Za-z]+)(?: ([0-9a-f]{8}))?")


def _crc(body: str) -> str:
    return f"{zlib.crc32(body.encode('utf-8')) & 0xFFFFFFFF:08x}"



def make_message(number, kind, with_crc=False):
    """Собирает строку: make_message(1, "PING") -> "1 PING"."""
    if isinstance(number, bool) or not isinstance(number, int):
        raise NumberError(f"номер должен быть int, получено {type(number).__name__}")
    if not 1 <= number <= MAX_NUMBER:
        raise NumberError(f"номер {number} вне диапазона 1..{MAX_NUMBER}")
    if kind not in KINDS:
        raise KindError(f"неизвестный тип {kind!r}")
    body = f"{number} {kind}"
    return f"{body} {_crc(body)}" if with_crc else body


def parse_message(line):
    """Разбирает строку в Message(number, kind) (ведёт себя как пара).

    Любое отклонение от формата -> подкласс ProtocolError.
    """
    if not isinstance(line, str):
        raise FormatError(f"ожидалась str, получено {type(line).__name__}", line)
    if not line.strip():
        raise EmptyLineError("пустая строка", line)
    if len(line) > MAX_LINE_LEN:
        raise FormatError(f"строка длиннее {MAX_LINE_LEN} символов", line)

    m = _LINE_RE.fullmatch(line)
    if m is None:
        raise FormatError(f"строка не по формату: {line!r}", line)
    digits, kind, crc = m.groups()

    if len(digits) > 1 and digits.startswith("0"):
        raise NumberError(f"ведущие нули в номере: {digits!r}", line)
    number = int(digits)
    if not 1 <= number <= MAX_NUMBER:
        raise NumberError(f"номер {number} вне диапазона 1..{MAX_NUMBER}", line)
    if kind not in KINDS:
        raise KindError(f"неизвестный тип {kind!r}", line)
    if crc is not None and crc != _crc(f"{digits} {kind}"):
        raise ChecksumError("CRC не совпал", line)

    return Message(number, kind)


_log_lock = threading.Lock()


def log_state(role: str, state: Union[int, str], text: str) -> None:
    """Печатает переход: [client] состояние 2: жду ответ...

    Если задана переменная PINGPONG_TS=1, перед строкой ставится время (мс):
    удобно показывать задержки на защите.
    """
    prefix = ""
    if os.environ.get("PINGPONG_TS"):
        now = time.time()
        prefix = time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now * 1000) % 1000:03d} "
    with _log_lock:
        print(f"{prefix}[{role}] состояние {state}: {text}", flush=True)
