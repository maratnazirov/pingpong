"""Тесты protocol.py: таблица «строка -> ожидаемый класс ошибки»."""
import unittest

from protocol import (ChecksumError, EmptyLineError, FormatError, KindError,
                      NumberError, ProtocolError, make_message, parse_message)


def _wrong_crc():
    good = make_message(1, "PING", with_crc=True)
    last = "0" if good[-1] != "0" else "1"
    return good[:-1] + last



TABLE = [
    ("пустая", "", EmptyLineError),
    ("только пробелы", "   ", EmptyLineError),
    ("верная", "1 PING", None),
    ("ведущий ноль", "01 PING", NumberError),
    ("нижний регистр", "1 ping", KindError),
    ("200 цифр", "1" * 200 + " PING", FormatError),
    ("арабская цифра", "١ PING", FormatError),
    ("неверная CRC", _wrong_crc(), ChecksumError),
]


class ProtocolTest(unittest.TestCase):
    def test_table(self):
        for title, line, error in TABLE:
            with self.subTest(title, line=line):
                if error is None:
                    self.assertEqual(parse_message(line), (1, "PING"))
                    continue
                with self.assertRaises(ProtocolError) as ctx:
                    parse_message(line)
                self.assertIs(type(ctx.exception), error)

    def test_valid_crc(self):
        line = make_message(7, "PONG", with_crc=True)
        self.assertEqual(parse_message(line), (7, "PONG"))


if __name__ == "__main__":
    unittest.main()
