"""client.py: шлёт PING, ждёт PONG с тем же номером, в конце печатает сводку.

Код завершения: 0, если все ответы верные; 1, если были ошибки или
прерывание; 2, если не удалось запуститься.
"""
import argparse  # парсинг аргументов командной строки
import os  # работа с файловой системой и процессами
import signal  # обработка сигналов ОС
import sys  # доступ к sys.exit и sys.stderr
import time  # замер времени

import common  # общие константы и утилиты
from channel import ChannelError, close_channel, open_channel, receive, send  # импорт API каналов
from protocol import PING, PONG, ProtocolError, log_state, make_message, parse_message  # импорт протокола


class Stats:  # класс для накопления статистики обмена
    def __init__(self):  # инициализация всех счётчиков нулями
        self.sent = self.ok = self.timeouts = self.foreign = self.bad = 0  # обнуляем счётчики
        self.times = []          # только по верным ответам

    def summary(self):  # формирует итоговую строку статистики
        return (f"отправлено {self.sent}, верных ответов {self.ok}, "  # строка с основными счётчиками
                f"таймаутов {self.timeouts}, чужих номеров {self.foreign}, "  # продолжение строки
                f"прочих ошибок {self.bad}\n"  # конец первой строки
                f"  время ответа: {common.format_times(self.times)}")  # добавляем статистику времён


def exchange(out, inp, role, stats, number):  # один обмен: отправить PING с номером number и проверить ответ
    line = make_message(number, PING)  # формируем строку PING (бросит ProtocolError при плохом номере)
    started = time.monotonic()  # запоминаем момент отправки
    send(out, line)  # отправляем запрос в канал
    stats.sent += 1  # увеличиваем счётчик отправленных
    log_state(role, 1, f"отправил {line!r}")  # логируем отправку

    reply = receive(inp, common.TIMEOUT)  # ждём ответа с таймаутом
    elapsed = time.monotonic() - started  # вычисляем время ответа
    if reply is None:  # если ответа не поступило
        stats.timeouts += 1  # фиксируем таймаут
        log_state(role, 2, f"таймаут: нет ответа на {number}")  # логируем таймаут
        return  # обмен закончен
    try:
        got, kind = parse_message(reply)  # разбираем полученный ответ
    except ProtocolError as e:  # если ответ не соответствует протоколу
        stats.bad += 1  # фиксируем ошибку формата
        log_state(role, 2, f"ошибка формата: {e}")  # логируем ошибку
        return  # обмен закончен
    if kind != PONG:  # если пришёл не PONG
        stats.bad += 1  # фиксируем ошибку типа
        log_state(role, 2, f"ошибка: вместо PONG пришёл {kind}")  # логируем
    elif got != number:  # если номер не совпадает с ожидаемым
        stats.foreign += 1  # фиксируем чужой номер
        log_state(role, 2, f"чужой номер: ждал {number}, получил {got}")  # логируем
    else:
        stats.ok += 1  # фиксируем успешный обмен
        stats.times.append(elapsed)  # сохраняем время успешного ответа
        log_state(role, 2, f"получил {reply!r} за {elapsed * 1000:.1f} мс")  # логируем успех


def run(out, inp, role, stats):  # автоматический режим: REQUEST_COUNT запросов подряд
    """out: куда пишем, inp: откуда читаем (в режиме --file это один канал)."""
    for number in range(1, common.REQUEST_COUNT + 1):  # перебираем номера запросов
        exchange(out, inp, role, stats, number)  # один обмен


def send_raw(out, inp, role, text):  # отправляет введённую строку как есть, без проверки протокола
    send(out, text)  # кладём строку в канал
    log_state(role, 1, f"отправил как есть {text!r}")  # логируем отправку
    reply = receive(inp, 0.5)  # ждём ответ совсем недолго: на неверные строки сервер не отвечает
    if reply is None:  # ответа нет — так и должно быть для строки не по протоколу
        log_state(role, 2, "сервер не ответил (строка не по протоколу, ошибка в окне сервера)")  # логируем
    else:  # на всякий случай показываем неожиданный ответ
        log_state(role, 2, f"неожиданный ответ {reply!r}")  # логируем


def run_interactive(out, inp, role, stats):  # интерактивный режим: команды вводит пользователь
    print("Интерактивный режим:\n"
          "  Enter           - PING со следующим номером\n"
          "  число           - PING с этим номером\n"
          "  любой текст     - отправить как есть (проверить реакцию сервера)\n"
          "  q               - выход")  # подсказка пользователю
    number = 0  # номер последнего отправленного PING
    while True:
        try:
            text = input("> ").strip()  # ждём ввод пользователя
        except (EOFError, KeyboardInterrupt):  # Ctrl+D или Ctrl+C — обычный выход
            print()
            return
        if text.lower() in ("q", "quit", "exit"):  # команда выхода
            return
        n = None  # номер PING, если введённое можно отправить как обычный PING
        if text == "":  # пустой ввод: следующий по порядку номер
            n = number + 1
        elif text.isascii() and text.isdigit():  # введено число: шлём PING с этим номером
            n = int(text)
        else:  # любой другой текст: если это верный PING (например "5 PING"), обмен обычный
            try:
                num, kind = parse_message(text)
                if kind == PING:
                    n = num
            except ProtocolError:  # иначе отправим строку как есть
                pass
        try:
            if n is not None:
                exchange(out, inp, role, stats, n)  # обычный обмен: PING и ожидание PONG
                number = n  # запоминаем номер для следующего Enter
            else:
                send_raw(out, inp, role, text)  # произвольная строка
        except (ProtocolError, ValueError) as e:  # номер вне диапазона, строка слишком длинная и т.п.
            print(f"нельзя отправить: {e}")


def _interrupt(signum, frame):  # обработчик SIGTERM — превращает его в KeyboardInterrupt
    raise KeyboardInterrupt  # генерируем прерывание


def main(argv=None):  # точка входа клиента
    parser = argparse.ArgumentParser(description="Клиент ping/pong")  # создаём парсер аргументов
    common.add_mode_arguments(parser)  # добавляем аргументы --dir / --file
    parser.add_argument("--name", type=common.client_name,  # аргумент: имя клиента
                        default=f"client{os.getpid()}", help="имя клиента")  # по умолчанию: client<PID>
    parser.add_argument("--keep", action="store_true",  # флаг: не удалять файлы после завершения
                        help="не удалять свои файлы при завершении")  # описание флага
    parser.add_argument("-i", "--interactive", action="store_true",  # флаг: интерактивный ввод
                        help="интерактивный режим: запросы шлёт пользователь")  # описание флага
    args = parser.parse_args(argv)  # разбираем аргументы
    signal.signal(signal.SIGTERM, _interrupt)  # устанавливаем обработчик SIGTERM

    stats = Stats()  # создаём объект статистики
    channels = []  # список открытых каналов для последующего закрытия
    own_paths = []  # пути файлов, которые создал клиент
    lock = None  # fd блокировки (None, если не взята)
    role = f"client {args.name}"  # строка роли для логирования
    interrupted = failed = False  # флаги прерывания и ошибки
    try:
        try:
            if args.file:  # режим одного общего файла
                channels.append(open_channel(args.file))  # открываем канал по указанному пути
                out = inp = channels[0]  # входной и выходной канал совпадают
            else:
                os.makedirs(args.dir, exist_ok=True)  # создаём папку, если её нет
                lock_file = common.lock_path(args.dir, args.name)  # путь к lock-файлу
                lock = common.try_lock(lock_file)  # пытаемся занять блокировку
                if lock is None:  # если блокировка занята — такой клиент уже запущен
                    print(f"клиент с именем {args.name!r} уже запущен", file=sys.stderr)  # сообщаем об ошибке
                    return 2  # выходим с кодом 2
                req, resp = common.pair_paths(args.dir, args.name)  # пути к файлам .req и .resp
                for path in (req, resp):         # остатки прошлого запуска
                    common.remove_if_exists(path)  # удаляем остатки от предыдущего запуска
                own_paths = [req, resp]  # запоминаем пути для очистки
                # .resp раньше .req: увидев .req, сервер найдёт обе половины
                inp = open_channel(resp, skip_history=False)  # открываем канал для чтения ответов
                channels.append(inp)  # регистрируем канал для закрытия
                out = open_channel(req)  # открываем канал для отправки запросов
                channels.append(out)  # регистрируем канал для закрытия
        except (OSError, ChannelError) as e:  # если не удалось открыть канал
            print(f"не удалось открыть канал: {e}", file=sys.stderr)  # выводим ошибку
            return 2  # завершаем с кодом 2

        try:
            if args.interactive:  # интерактивный режим
                run_interactive(out, inp, role, stats)  # запросы шлёт пользователь
            else:
                run(out, inp, role, stats)  # запускаем основной цикл обмена
        except KeyboardInterrupt:  # при Ctrl+C или SIGTERM
            interrupted = True  # фиксируем прерывание
        except (OSError, ChannelError) as e:  # при ошибке канала во время работы
            failed = True  # фиксируем сбой
            log_state(role, "ошибка", f"канал: {e}")  # логируем ошибку
    finally:
        for channel in channels:  # закрываем все открытые каналы
            close_channel(channel)  # закрываем канал
        if not args.keep:  # если флаг --keep не указан
            for path in own_paths:               # сначала .req, потом .resp
                common.remove_if_exists(path)  # удаляем файлы клиента
        if lock is not None:  # если блокировка была взята
            common.release_lock(lock, common.lock_path(args.dir, args.name))  # освобождаем блокировку

    print(f"=== сводка клиента {args.name} ===\n  {stats.summary()}", flush=True)  # печатаем итоговую сводку
    expected = stats.sent if args.interactive else common.REQUEST_COUNT  # сколько верных ответов ждём
    success = stats.ok == expected and not (interrupted or failed)  # проверяем полный успех
    return 0 if success else 1  # возвращаем код завершения


if __name__ == "__main__":  # запуск как скрипт
    sys.exit(main())  # вызываем main и передаём код завершения
