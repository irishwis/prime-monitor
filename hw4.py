"""Утренняя выручка ПРАЙМ. Запуск из корня проекта через uv run hw4.py."""
import argparse
import json
import logging
import os
import platform
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import Counter
from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen
from xml.etree import ElementTree as ET

DAY = timedelta(days=1)
CACHE = Path("data/hw4.sqlite3")
URL = "https://www.cbr.ru/scripts/XML_daily.asp"
PG = """
SELECT (paid_at AT TIME ZONE 'UTC')::date AS day, count(*),
       count(*) FILTER (WHERE status = 'success'),
       round(coalesce(sum(amount::numeric) FILTER (WHERE status = 'success'), 0) * 100)::bigint
FROM prime.payments
WHERE paid_at >= %(start)s AND paid_at < %(end)s
GROUP BY 1 ORDER BY 1
"""
CH = """
SELECT toDate(paid_at, 'UTC') AS day, count(), countIf(status = 'success'),
       toInt64(round(sumIf(toDecimal128(toString(amount), 4), status = 'success') * 100))
FROM prime.payments
WHERE paid_at >= toDateTime({start:String}, 'UTC')
  AND paid_at < toDateTime({end:String}, 'UTC')
GROUP BY day ORDER BY day
"""


def period(variant):
    if variant < 1:
        raise ValueError("Номер варианта должен быть положительным")
    return date(2025, 4, 7) + DAY * (variant - 1), ("USD", "CNY", "JPY")[(variant - 1) % 3]


def pg_connect():
    import psycopg

    dsn = os.environ["PRIME_DSN"].replace("postgresql+psycopg://", "postgresql://", 1)
    return psycopg.connect(dsn, connect_timeout=10, autocommit=True, options="-c timezone=UTC")


def my_variant():
    with pg_connect() as conn:
        row = conn.execute("SELECT variant FROM prime.hw3_variants WHERE login=current_user").fetchone()
    if not row:
        raise ValueError("Вариант не найден")
    return int(row[0])


@contextmanager
def query_for(db, first, length):
    end = first + DAY * length
    if db == "pg":
        bounds = {key: datetime.combine(d, datetime.min.time(), tzinfo=timezone.utc)
                  for key, d in (("start", first), ("end", end))}
        with pg_connect() as conn:
            yield lambda: conn.execute(PG, bounds).fetchall()
    else:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=os.environ["CH_HOST"], port=int(os.environ["CH_PORT"]),
            username=os.environ["CH_USER"], password=os.environ["CH_PASSWORD"],
            database=os.getenv("CH_DATABASE") or "prime", secure=True,
            connect_timeout=10, send_receive_timeout=90,
        )
        bounds = {"start": f"{first} 00:00:00", "end": f"{end} 00:00:00"}
        with closing(client):
            yield lambda: client.query(CH, parameters=bounds).result_rows


def calendar(rows, first, length):
    result = {str(first + DAY * i): [0, 0, 0] for i in range(length)}
    for day, attempts, successful, kopecks in rows:
        if str(day) not in result:
            raise ValueError(f"Дата за пределами периода {day}")
        result[str(day)] = [int(attempts), int(successful), int(kopecks)]
    return result


def peak_mib():
    if sys.platform == "win32":
        import psutil
        return psutil.Process().memory_info().peak_wset / 2**20
    import resource
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (2**20 if sys.platform == "darwin" else 2**10)


def worker(db, start, length, repeats):
    times = []
    with query_for(db, start, length) as query:
        baseline = calendar(query(), start, length)
        for _ in range(repeats):
            before = time.perf_counter_ns()
            rows = query()
            times.append((time.perf_counter_ns() - before) / 1e6)
            compare(baseline, calendar(rows, start, length))
        peak = peak_mib()
    return {"rows": baseline, "times": times, "peak": peak}


def compare(left, right):
    for day in sorted(left.keys() | right.keys()):
        if left.get(day) != right.get(day):
            raise SystemExit(f"Расхождение за {day}: {left.get(day)} / {right.get(day)}")


def benchmark(variant, lengths, repeats):
    start, _ = period(variant)
    lines = ["## Сверка PostgreSQL и ClickHouse",
             f"Локальный Python {platform.python_version()}, {platform.system()} {platform.release()}. "
             "Обе базы на удаленных учебных серверах. Для каждой базы и периода отдельный процесс, "
             "один прогрев. Время включает передачу данных до получения всех строк. "
             "Пик RSS включает драйвер и интерпретатор. Память сервера не измерялась.",
             "| Даты UTC | Попытки | База | Время, мс | Медиана, мс | Размах, мс | Пик RSS, МиБ |",
             "|---|---:|---|---|---:|---:|---:|"]
    for length in lengths:
        runs = []
        for db in ("pg", "ch"):
            cmd = [sys.executable, str(Path(__file__).resolve()), "_worker",
                   "--db", db, "--variant", str(variant), "--days", str(length),
                   "--repeats", str(repeats)]
            runs.append(json.loads(subprocess.check_output(cmd, encoding="utf-8")))
        compare(runs[0]["rows"], runs[1]["rows"])
        for name, run in zip(("PostgreSQL", "ClickHouse"), runs):
            times = run["times"]
            attempts = sum(row[0] for row in run["rows"].values())
            values = ", ".join(f"{x:.2f}" for x in times)
            lines.append(f"| {start} - {start + (length-1)*DAY} | {attempts} | {name} | {values} | "
                         f"{statistics.median(times):.2f} | {max(times)-min(times):.2f} | {run['peak']:.2f} |")
    lines += ["", "По каждому дню совпали число попыток, успешные платежи и выручка в копейках. "
              "Недельный период соответствует заданию. Более длинные периоды позволяют оценить влияние "
              "объема данных. Медиана уменьшает влияние разовых сетевых задержек."]
    return "\n".join(lines)


def fetch(day):
    params = urlencode({"date_req": day.strftime("%d/%m/%Y")})
    with urlopen(f"{URL}?{params}", timeout=7) as response:
        return response.read()


def parse(xml, currency, day):
    root = ET.fromstring(xml)
    effective = datetime.strptime(root.attrib["Date"], "%d.%m.%Y").date()
    if effective > day:
        raise ValueError("Курс из будущего")
    node = root.find(f"./Valute[CharCode='{currency}']")
    if node is None:
        raise ValueError("Валюта отсутствует")
    unit = node.findtext("VunitRate")
    if unit:
        rate = Decimal(unit.replace(",", "."))
    else:
        nominal = int(node.findtext("Nominal", "0"))
        if nominal <= 0:
            raise ValueError("Неверный номинал")
        rate = Decimal(node.findtext("Value", "").replace(",", ".")) / nominal
    if not rate.is_finite() or rate <= 0:
        raise ValueError("Неверный курс")
    return str(effective), rate


def download(day, currency, get=fetch, pause=time.sleep):
    for attempt in range(1, 4):
        try:
            xml = get(day)
            effective, rate = parse(xml, currency, day)
            return (effective, rate, xml), ""
        except HTTPError as exc:
            reason = f"HTTP {exc.code}"
            retry = exc.code == 429 or 500 <= exc.code < 600
        except (URLError, TimeoutError, OSError) as exc:
            reason, retry = type(exc).__name__, True
        except (ET.ParseError, ValueError, KeyError, InvalidOperation) as exc:
            reason, retry = f"Ошибка XML ({type(exc).__name__})", False
        logging.warning("%s %s попытка %d: %s", day, currency, attempt, reason)
        if not retry or attempt == 3:
            return None, reason
        pause(attempt)


def open_cache(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=10)
    db.execute("""CREATE TABLE IF NOT EXISTS rates (
        day TEXT, currency TEXT, effective TEXT, rate TEXT, xml BLOB,
        PRIMARY KEY(day, currency))""")
    return db


def rate_for(db, day, currency, get=fetch, pause=time.sleep, refresh=False):
    cached = db.execute("SELECT effective, rate FROM rates WHERE day=? AND currency=?",
                        (str(day), currency)).fetchone()
    if cached and not refresh:
        return cached[0], Decimal(cached[1]), ""
    data, reason = download(day, currency, get, pause)
    if not data:
        if cached:
            return cached[0], Decimal(cached[1]), "Сохранен прежний курс: " + reason
        return "", None, reason
    effective, rate, xml = data
    with db:
        db.execute("""INSERT INTO rates VALUES (?,?,?,?,?)
                      ON CONFLICT(day,currency) DO UPDATE SET
                      effective=excluded.effective, rate=excluded.rate, xml=excluded.xml""",
                   (str(day), currency, effective, str(rate), xml))
    return effective, rate, ""


def report(db, payments, currency, get=fetch, pause=time.sleep):
    rows = []
    for day, (attempts, successful, kopecks) in payments.items():
        effective, rate, reason = rate_for(db, date.fromisoformat(day), currency, get, pause)
        rub = Decimal(kopecks) / 100
        foreign = (rub / rate).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) if rate else ""
        rows.append([day, attempts, successful, kopecks, f"{rub:.2f}", currency,
                     effective, rate or "", foreign, reason])
    return rows


def table(rows):
    head = "| День UTC | Попытки | Успешные | Копейки | Рубли | Валюта | Дата курса | Руб. за ед. | В валюте | Причина пропуска |"
    return "\n".join([head, "|---|---:|---:|---:|---:|---|---|---:|---:|---|"] +
                     ["| " + " | ".join(map(str, row)) + " |" for row in rows])


def check(condition, message):
    if not condition:
        raise ValueError(message)


def checks(source, payments, currency):
    """Повторяем четыре сценария на сохраненных XML в отдельных тестовых базах."""
    xmls = {day: xml for day, xml in source.execute(
        "SELECT day, xml FROM rates WHERE currency=?", (currency,)) if day in payments}
    check(len(xmls) == 7, "Для проверки нужны курсы за все семь дней. Повторите report.")
    chosen = max(payments, key=lambda d: payments[d][2])
    calls = Counter()

    def fake(day):
        calls[str(day)] += 1
        if str(day) == chosen and status:
            raise HTTPError(URL, status, "test", {}, None)
        return xmls[str(day)]

    def run(db):
        calls.clear()
        rows = report(db, payments, currency, fake, lambda seconds: None)
        check([r[:4] for r in rows] == [[d, *v] for d, v in payments.items()], "Изменились платежи")
        count = db.execute("SELECT count(*) FROM rates").fetchone()[0]
        missing = [r[0] for r in rows if r[8] == ""]
        check(missing == ([chosen] if status else []), "Неверное число пропусков")
        check(count == (6 if status else 7), "Неверное число записей")
        log.append(f"| {label} | {sum(calls.values())} | {calls[chosen]} | {count} | {len(missing)} | {len(rows)} |")
        return rows

    log = ["## Проверки загрузки", f"Проверяемый день {chosen}. Ответы ЦБ воспроизведены из локальных XML. "
           "В каждом сценарии сверены все рублевые показатели.",
           "| Сценарий | Всего запросов | За выбранный день | Записей | Пропусков | Дней с рублями |",
           "|---|---:|---:|---:|---:|---:|"]
    with TemporaryDirectory() as folder:
        with closing(open_cache(Path(folder) / "test.db")) as db:
            status, label = 503, "503, пустая база"
            run(db)
            check(calls[chosen] == 3 and sum(calls.values()) == 9, "Повторы 503")
            status, label = 0, "Восстановление"
            before = run(db)
            check(calls == {chosen: 1}, "Лишние запросы при восстановлении")
            label = "Повтор"
            check(run(db) == before and not calls, "Повторный запуск")
            root = ET.fromstring(xmls[chosen])
            node = root.find(f"./Valute[CharCode='{currency}']")
            nominal = int(node.findtext("Nominal"))
            old = parse(xmls[chosen], currency, date.fromisoformat(chosen))[1]
            corrected = old * Decimal("1.05")
            if node.find("VunitRate") is None:
                ET.SubElement(node, "VunitRate")
            node.find("VunitRate").text = format(corrected, "f").replace(".", ",")
            node.find("Value").text = format(corrected * nominal, "f").replace(".", ",")
            changed_xml = ET.tostring(root, encoding="utf-8")
            rate_for(db, date.fromisoformat(chosen), currency, lambda day: changed_xml, refresh=True)
            after = report(db, payments, currency, fake)
            check(not calls, "Лишние запросы при обновлении")
            for a, b in zip(before, after):
                check(a[:7] == b[:7], "Изменились исходные показатели")
                if a[0] != chosen:
                    check(a == b, "Изменился другой день")
                else:
                    check(b[7] == corrected, "Курс не обновился")
                    comparison = f"За {chosen} при выручке {a[4]} руб. курс изменился с {a[7]} до {b[7]} руб. за единицу. Сумма в {currency} изменилась с {a[8]} до {b[8]}."
            n = db.execute("SELECT count(*) FROM rates WHERE day=? AND currency=?", (chosen, currency)).fetchone()[0]
            check(n == 1, "Дубликат после обновления")
        with closing(open_cache(Path(folder) / "403.db")) as db:
            status, label = 403, "403, новая база"
            run(db)
            check(calls[chosen] == 1 and sum(calls.values()) == 7, "Повторы 403")
    log += ["", "## Исправление курса в тестовой копии", comparison,
            "В XML курс увеличен на 5%, Value пересчитан с учетом Nominal. "
            "После обновления по ключу осталась одна запись. Рублевые показатели и шесть остальных строк совпали.",
            f"Для повторной загрузки после публикации исправления ЦБ используется команда "
            f"`uv run python hw4.py refresh --date {chosen} --currency {currency}`."]
    return "\n".join(log)


def main():
    from dotenv import load_dotenv
    load_dotenv(Path(".env"), encoding="utf-8-sig", interpolate=False)
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["report", "compare", "refresh", "build", "_worker"])
    parser.add_argument("--variant", type=int)
    parser.add_argument("--days", type=int, nargs="+", default=[7])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--currency", choices=["USD", "CNY", "JPY"])
    parser.add_argument("--db", choices=["pg", "ch"], default="pg")
    args = parser.parse_args()
    if args.repeats < 3 or min(args.days) < 1:
        parser.error("Нужно минимум три повтора и хотя бы один день")
    if args.action == "refresh":
        if not args.date or not args.currency:
            parser.error("Укажите --date и --currency")
        with closing(open_cache(CACHE)) as db:
            effective, rate, reason = rate_for(db, args.date, args.currency, refresh=True)
            if reason:
                raise SystemExit(reason)
            print(args.date, args.currency, effective, rate)
        return
    v = args.variant if args.variant is not None else my_variant()
    start, currency = period(v)
    if args.action == "_worker":
        print(json.dumps(worker(args.db, start, args.days[0], args.repeats)))
        return
    if args.action == "compare":
        print(benchmark(v, args.days, args.repeats))
        return
    with query_for("pg", start, 7) as query:
        payments = calendar(query(), start, 7)
    with closing(open_cache(CACHE)) as db:
        rows = report(db, payments, currency)
        print(f"Вариант {v}, {start} - {start+6*DAY}, {currency}")
        print(table(rows), flush=True)
        if args.action == "report":
            return
        tests = checks(db, payments, currency)
    results = benchmark(v, [7, 30, 90], args.repeats)
    text = f"""# Утренняя выручка ПРАЙМ

Ирина Рубан · вариант {v} · {start} - {start+6*DAY} UTC · {currency}

## Как запустить

Клонировать репозиторий и открыть ветку с решением. В корне создать `.env` по `.env.example` с настройками из `/db`.

```bash
git clone -b feature/hw4 https://github.com/irishwis/prime-monitor.git
cd prime-monitor
uv sync
uv run python hw4.py report --variant {v}
uv run python hw4.py compare --variant {v} --days 7 30 90 --repeats {args.repeats}
uv run python hw4.py build --variant {v} --repeats {args.repeats}
```

Без параметра `--variant` номер определяется по логину PostgreSQL.
Команда `build` создает файл с результатами. При повторном запуске запись идет в `HW4.generated.md`, чтобы сохранить ручные правки.

## Выручка за неделю

Попытки включают все платежи. В выручку входят только платежи со статусом `success`.
Сумму в рублях делим на цену единицы валюты и округляем до сотых. В выходной может действовать курс предыдущего дня.

{table(rows)}

{tests}

{results}

## Выводы по замерам

[Указать выбор для недели, сравнить медианы с разбросом и объяснить разницу во времени и памяти.]

[Сопоставить периоды по числу платежей и времени. Указать, какой замер нужен для годового отчета.]
"""
    target = Path("HW4.md")
    if target.exists():
        target = Path("HW4.generated.md")
    tmp = target.with_suffix(".md.tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(target)
    print(results)
    print("Сохранено", target)


if __name__ == "__main__":
    logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.WARNING)
    logging.getLogger("clickhouse_connect").disabled = True
    logging.getLogger("urllib3").setLevel(logging.CRITICAL)
    try:
        main()
    except KeyError as exc:
        logging.error("Проверьте наличие настройки %s в .env", exc.args[0])
        sys.exit(1)
    except Exception as exc:
        logging.error("Сбой %s: %s", sys.argv[1] if len(sys.argv) > 1 else "CLI", type(exc).__name__)
        sys.exit(1)

