#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Генератор суррогатных данных для OLTP-базы «Склад» (PostgreSQL, схема wh).

Режимы (подкоманды):
  init       первичная генерация: справочники + история работы склада (1–3 года)
  increment  очередная порция событий: новые документы и движения, изменение части
             существующих атрибутов, при желании — заведомо некорректные строки
  verify     проверка логической согласованности данных в источнике

Примеры:
  python generator.py init --apply-ddl 01_oltp_schema.sql --years 2 --movements 600000
  python generator.py increment --days 3 --bad-rows 12
  python generator.py verify

Подключение: параметр --dsn (Data Source Name, строка подключения) или переменная
окружения WAREHOUSE_DSN; по умолчанию postgresql://postgres:postgres@localhost:5432/warehouse

Воспроизводимость. Все случайные величины зависят только от --seed и от состояния БД:
  * свойства сущностей (цена, популярность, ассортимент склада, основной поставщик)
    вычисляются детерминированно из seed и идентификатора, поэтому генератор «узнаёт»
    мир по БД и не хранит собственного состояния;
  * поток случайных чисел для событий инициализируется от seed и даты последнего движения.
Одинаковые seed и параметры на пустой БД дают одинаковые данные.

Логика модели:
  * товар имеет популярность (тяжёлый хвост) и сезонный профиль категории;
  * у склада свой ассортимент (около 55 % товаров), у товара — основной и запасной поставщик;
  * отгрузки не превышают остаток на складе; приходы делаются по заказам при падении
    остатка ниже точки заказа с задержкой, равной сроку поставки (lead time) поставщика;
  * приходы проводятся утром (07:00–11:00), отгрузки днём (11:00–20:00), поэтому остаток
    при хронологическом пересчёте никогда не уходит в минус для «чистых» данных;
  * движение создаётся для каждой позиции документа и повторяет её количество и цену.
"""
import argparse
import csv
import hashlib
import math
import os
import random
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import psycopg

TZ = timezone(timedelta(hours=3))          # Москва (UTC+3, без перехода на летнее время)
SCHEMA = "wh"
DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/warehouse"

MT_RECEIPT, MT_SHIPMENT = 1, 2

# --------------------------------------------------------------------------
# Предметная область: категории, сезонность, названия
# --------------------------------------------------------------------------

# (родительская категория, [(дочерняя, сезонный профиль, диапазон цены, единица)])
CATEGORY_TREE = [
    ("Бытовая техника", [("Крупная бытовая техника", "flat", (15000, 90000), "шт"),
                         ("Мелкая бытовая техника", "holiday", (1500, 15000), "шт")]),
    ("Электроника", [("Смартфоны и планшеты", "holiday", (8000, 120000), "шт"),
                     ("Аксессуары", "holiday", (300, 5000), "шт")]),
    ("Продукты питания", [("Бакалея", "flat", (50, 600), "кг"),
                          ("Напитки", "summer", (40, 400), "л")]),
    ("Одежда и обувь", [("Зимняя одежда", "winter", (2000, 25000), "шт"),
                        ("Летняя одежда", "summer", (500, 6000), "шт")]),
    ("Спорт и отдых", [("Зимний спорт", "winter", (1500, 60000), "шт"),
                       ("Летний отдых", "summer", (500, 30000), "шт")]),
    ("Товары для дома", [("Посуда", "flat", (200, 6000), "шт"),
                         ("Текстиль", "winter", (300, 8000), "шт")]),
    ("Канцелярия", [("Бумажная продукция", "school", (30, 500), "уп"),
                    ("Письменные принадлежности", "school", (20, 400), "уп")]),
    ("Автотовары", [("Автохимия", "flat", (150, 2500), "шт"),
                    ("Шины и диски", "tyres", (3000, 30000), "шт")]),
]

PROFILES = {  # множитель спроса по месяцам, январь … декабрь
    "flat":    [1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0],
    "holiday": [0.9, 0.8, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 1.0, 1.1, 1.5, 1.9],
    "winter":  [1.6, 1.4, 0.9, 0.6, 0.5, 0.4, 0.4, 0.5, 0.8, 1.2, 1.6, 1.9],
    "summer":  [0.5, 0.5, 0.7, 1.0, 1.4, 1.8, 1.9, 1.7, 1.0, 0.7, 0.5, 0.5],
    "school":  [0.7, 0.7, 0.8, 0.8, 0.7, 0.6, 0.9, 1.9, 2.0, 1.0, 0.8, 0.7],
    "tyres":   [0.6, 0.6, 1.0, 1.8, 1.3, 0.7, 0.6, 0.7, 1.2, 1.9, 1.4, 0.9],
}
DOW = [1.0, 1.0, 1.0, 1.0, 1.0, 0.35, 0.15]   # коэффициент по дням недели, пн … вс
AVG_DOW = sum(DOW) / 7

NOUNS = {
    "Крупная бытовая техника": ["Холодильник", "Стиральная машина", "Посудомоечная машина", "Электроплита", "Морозильная камера"],
    "Мелкая бытовая техника": ["Чайник", "Блендер", "Пылесос", "Утюг", "Тостер", "Мультиварка"],
    "Смартфоны и планшеты": ["Смартфон", "Планшет", "Умные часы"],
    "Аксессуары": ["Чехол", "Зарядное устройство", "Наушники", "Кабель USB-C", "Защитное стекло"],
    "Бакалея": ["Рис", "Гречка", "Макароны", "Сахар", "Мука", "Чай чёрный", "Кофе молотый"],
    "Напитки": ["Вода минеральная", "Сок яблочный", "Лимонад", "Квас", "Морс клюквенный"],
    "Зимняя одежда": ["Пуховик", "Шапка вязаная", "Перчатки", "Шарф шерстяной", "Зимние ботинки"],
    "Летняя одежда": ["Футболка", "Шорты", "Сандалии", "Кепка", "Платье летнее"],
    "Зимний спорт": ["Лыжи", "Сноуборд", "Коньки", "Шлем горнолыжный", "Санки"],
    "Летний отдых": ["Палатка", "Спальный мешок", "Велосипед", "Надувной матрас", "Мангал"],
    "Посуда": ["Сковорода", "Кастрюля", "Набор тарелок", "Чайный сервиз", "Нож поварской"],
    "Текстиль": ["Плед", "Комплект постельного белья", "Полотенце", "Одеяло", "Подушка"],
    "Бумажная продукция": ["Тетрадь", "Блокнот", "Бумага офисная А4", "Альбом для рисования"],
    "Письменные принадлежности": ["Ручка шариковая", "Карандаши цветные", "Маркер", "Фломастеры"],
    "Автохимия": ["Омывающая жидкость", "Моторное масло", "Антифриз", "Автошампунь"],
    "Шины и диски": ["Шина летняя", "Шина зимняя", "Диск литой", "Диск штампованный"],
}
BRANDS = ["Атлант", "Вега", "Горизонт", "Заря", "Импульс", "Контур", "Ладога", "Меридиан",
          "Нева", "Орбита", "Полюс", "Радуга", "Сокол", "Тайга", "Фаворит", "Эталон"]

WAREHOUSES = [
    ("WH-MSK", "Центральный склад", "Москва"),
    ("WH-SPB", "Северо-Западный склад", "Санкт-Петербург"),
    ("WH-KZN", "Склад Поволжье", "Казань"),
    ("WH-EKB", "Уральский склад", "Екатеринбург"),
    ("WH-NSK", "Сибирский склад", "Новосибирск"),
    ("WH-KRD", "Южный склад", "Краснодар"),
    ("WH-ROV", "Склад Ростов", "Ростов-на-Дону"),
    ("WH-NNV", "Склад Нижний Новгород", "Нижний Новгород"),
]
CITIES = ["Москва", "Санкт-Петербург", "Казань", "Екатеринбург", "Новосибирск", "Краснодар",
          "Ростов-на-Дону", "Нижний Новгород", "Самара", "Воронеж", "Пермь", "Уфа", "Тюмень"]
SUP_A = ["Альфа", "Бета", "Вектор", "Гранит", "Дельта", "Эверест", "Зенит", "Исток", "Капитал",
         "Лидер", "Магнит", "Нова", "Орион", "Прогресс", "Ресурс", "Сигма", "Титан", "Урал", "Феникс", "Центр"]
SUP_B = ["Трейд", "Снаб", "Опт", "Логистик", "Групп", "Компани", "Сервис", "Торг"]
CUS_A = ["Ритейл", "Маркет", "Гипер", "Мега", "Супер", "Домовой", "Городской", "Семейный",
         "Удачный", "Центральный", "Народный", "Express", "Быстрый", "Доступный"]
CUS_B = ["Плюс", "Сеть", "Торг", "Маркет", "Дом", "Базар", "Холл", "Стор"]


# --------------------------------------------------------------------------
# Детерминированные «случайности»
# --------------------------------------------------------------------------

_SEED = 42


def u(*parts):
    """Число из [0, 1), зависящее только от seed и ключей (не от порядка вызовов)."""
    h = hashlib.blake2b(f"{_SEED}|{'|'.join(map(str, parts))}".encode(), digest_size=8).digest()
    return int.from_bytes(h, "big") / 2 ** 64


def rng_for(*parts):
    h = hashlib.blake2b(f"{_SEED}|{'|'.join(map(str, parts))}".encode(), digest_size=8).digest()
    return random.Random(int.from_bytes(h, "big"))


def inn10(r, n):
    """Десятизначный ИНН (идентификационный номер налогоплательщика) юрлица с верной контрольной цифрой.
    Семь средних цифр однозначно задаются номером n, поэтому ИНН уникальны внутри таблицы."""
    d = [int(c) for c in f"{r.choice([77, 78, 16, 66, 54, 23, 61, 52, 63, 36])}"]
    d += [int(c) for c in f"{(n * 7919 + 1000003) % 10_000_000:07d}"]
    k = [2, 4, 10, 3, 5, 9, 4, 6, 8]
    d.append(sum(a * b for a, b in zip(d, k)) % 11 % 10)
    return "".join(map(str, d))


# --------------------------------------------------------------------------
# Строки справочников (детерминированы по идентификатору)
# --------------------------------------------------------------------------

CHILD_CATS = [(p, c, prof, pr, unit) for p, kids in CATEGORY_TREE for c, prof, pr, unit in kids]
CHILD_BY_NAME = {c: (prof, pr, unit) for _, c, prof, pr, unit in CHILD_CATS}


def qty_scale(price):
    """Типичное количество в одной позиции документа: дорогое — штуки, дешёвое — десятки."""
    return max(1, round(300 / price ** 0.55))


def product_row(pid, child_ids):
    """child_ids: {имя дочерней категории: category_id}. Возвращает кортеж для INSERT в product."""
    r = rng_for("product", pid)
    parent, child, prof, (lo, hi), unit = CHILD_CATS[int(u("cat", pid) * len(CHILD_CATS))]
    price = round(math.exp(r.uniform(math.log(lo), math.log(hi))), 2)
    sale = max(1.0, round(price, 0 if price > 100 else 2))
    purchase = round(sale * r.uniform(0.62, 0.82), 2)
    name = f"{r.choice(NOUNS[child])} {r.choice(BRANDS)} {r.choice('ABCDEFGHKMNPRSTX')}{r.randint(10, 999)}"
    pop = popularity(pid)
    min_stock = max(2, round(qty_scale(sale) * (2 + 2 * min(pop, 5))))
    return (pid, f"SKU-{pid:06d}", name, child_ids[child], unit, purchase, sale, min_stock, True)


def popularity(pid):
    return rng_for("pop", pid).lognormvariate(0, 1.1)


def supplier_row(sid):
    r = rng_for("supplier", sid)
    name = f"ООО «{r.choice(SUP_A)}-{r.choice(SUP_B)}»"
    return (sid, name, inn10(r, sid), r.choice(CITIES), r.randint(2, 14), True)


def customer_row(cid):
    r = rng_for("customer", cid)
    name = f"{r.choice(['ООО', 'АО', 'ЗАО'])} «{r.choice(CUS_A)} {r.choice(CUS_B)}»"
    return (cid, name, inn10(r, cid), r.choice(CITIES), True)


# --------------------------------------------------------------------------
# Мир (состояние, прочитанное из БД) и приёмники строк
# --------------------------------------------------------------------------

class Prod:
    __slots__ = ("pid", "cat", "sale", "purchase", "min_stock", "active", "prof", "w", "qs")


class World:
    def __init__(self, conn):
        c = conn.cursor()
        cat_prof = {}
        c.execute("SELECT category_id, name FROM category")
        for cid, name in c.fetchall():
            if name in CHILD_BY_NAME:
                cat_prof[cid] = CHILD_BY_NAME[name][0]
        self.wh = [r[0] for r in conn.execute("SELECT warehouse_id FROM warehouse ORDER BY 1")]
        self.whf = {w: 0.6 + 0.8 * u("whf", w) for w in self.wh}
        self.products = {}
        for pid, cat, purchase, sale, ms, active in conn.execute(
                "SELECT product_id, category_id, purchase_price, sale_price, min_stock_qty, is_active "
                "FROM product ORDER BY 1"):
            p = Prod()
            p.pid, p.cat, p.purchase, p.sale, p.min_stock, p.active = pid, cat, float(purchase), float(sale), float(ms), active
            p.prof = PROFILES[cat_prof.get(cat, "flat")]
            p.w = popularity(pid)
            p.qs = qty_scale(p.sale)
            self.products[pid] = p
        self.suppliers = {sid: (lead, act) for sid, lead, act in
                          conn.execute("SELECT supplier_id, lead_time_days, is_active FROM supplier ORDER BY 1")}
        self.sup_factor = {sid: 0.97 + 0.06 * u("sf", sid) for sid in self.suppliers}
        cust = [(cid) for (cid,) in conn.execute("SELECT customer_id FROM customer WHERE is_active ORDER BY 1")]
        self.cust_ids = cust
        cw, acc = [], 0.0
        for cid in cust:
            acc += rng_for("cw", cid).lognormvariate(0, 1.0)
            cw.append(acc)
        self.cust_cw = cw
        self.cust_disc = {cid: 1 - 0.02 * int(u("tier", cid) * 4) for cid in cust}
        # остатки
        self.stock = {}
        for wid, pid, q in conn.execute("SELECT warehouse_id, product_id, quantity FROM stock_balance"):
            self.stock[(wid, pid)] = int(round(float(q)))
        # поставщики по «рандеву-хешированию»: добавление поставщика почти не меняет прежние пары
        active_sup = [s for s, (_, a) in self.suppliers.items() if a]
        self.top2 = {}
        for pid in self.products:
            ranked = sorted(active_sup, key=lambda s: -u("sup", pid, s))
            self.top2[pid] = ranked[:2]
        # ассортимент склада
        self.pairs = {w: [pid for pid, p in self.products.items()
                          if u("pair", w, pid) < 0.55 and (p.active or self.stock.get((w, pid), 0) > 0)]
                      for w in self.wh}
        self.active_pairs = {w: [pid for pid in self.pairs[w] if self.products[pid].active] for w in self.wh}
        # ключи нумерации
        def mx(t, col):
            return conn.execute(f"SELECT coalesce(max({col}), 0) FROM {t}").fetchone()[0]
        self.next_receipt, self.next_receipt_item = mx("receipt", "receipt_id") + 1, mx("receipt_item", "receipt_item_id") + 1
        self.next_shipment, self.next_shipment_item = mx("shipment", "shipment_id") + 1, mx("shipment_item", "shipment_item_id") + 1
        self.next_movement = mx("movement", "movement_id") + 1
        # сезонные суммы: Σ w·f(m) по складу (веса выбора) и среднее для масштабирования числа документов
        self.cum_w, self.season = {}, {}
        for w in self.wh:
            pids = self.pairs[w]
            base = sum(self.products[p].w for p in pids) or 1.0
            for m in range(12):
                acc, cum = 0.0, []
                for p in pids:
                    acc += self.products[p].w * self.products[p].prof[m]
                    cum.append(acc)
                self.cum_w[(w, m)] = cum
                self.season[(w, m)] = (acc / base) if pids else 1.0


class CountSink:
    """Приёмник для пробного прогона: только считает строки."""
    def __init__(self):
        self.n = defaultdict(int)

    def add(self, table, row):
        self.n[table] += 1

    def end_of_day(self):
        pass

    def finish(self):
        pass


class PgSink:
    """Буферизует строки и сливает через COPY в порядке внешних ключей."""
    COLS = {
        # created_at / modified_at (последние два столбца) = модельное время события
        "receipt": "receipt_id, doc_number, supplier_id, warehouse_id, receipt_dt, status, created_at, modified_at",
        "receipt_item": "receipt_item_id, receipt_id, product_id, quantity, unit_price, created_at, modified_at",
        "shipment": "shipment_id, doc_number, customer_id, warehouse_id, shipment_dt, status, created_at, modified_at",
        "shipment_item": "shipment_item_id, shipment_id, product_id, quantity, unit_price, created_at, modified_at",
        "movement": "movement_id, movement_dt, movement_type_id, product_id, warehouse_id, quantity, "
                    "unit_price, supplier_id, customer_id, receipt_item_id, shipment_item_id, created_at, modified_at",
    }
    ORDER = ["receipt", "receipt_item", "shipment", "shipment_item", "movement"]

    def __init__(self, conn, flush_rows=150_000):
        self.conn, self.flush_rows = conn, flush_rows
        self.buf = {t: [] for t in self.ORDER}
        self.n = defaultdict(int)

    def add(self, table, row):
        self.buf[table].append(row)
        self.n[table] += 1

    def end_of_day(self):
        if len(self.buf["movement"]) >= self.flush_rows:
            self._flush()

    def finish(self):
        self._flush()

    def _flush(self):
        cur = self.conn.cursor()
        for t in self.ORDER:
            if not self.buf[t]:
                continue
            with cur.copy(f"COPY {t} ({self.COLS[t]}) FROM STDIN") as cp:
                for row in self.buf[t]:
                    cp.write_row(row)
            self.buf[t].clear()


# --------------------------------------------------------------------------
# Симуляция работы склада
# --------------------------------------------------------------------------

def trend(day):
    return 1.015 ** ((day - date(2020, 1, 1)).days / 30.4)


class Simulator:
    CYCLE_DAYS = 9      # на сколько дней спроса заказывается партия сверх точки заказа

    def __init__(self, world, rng, sink, rate, price_anchor):
        self.w, self.rng, self.sink, self.rate, self.anchor = world, rng, sink, rate, price_anchor
        self._draws_cache = {}

    # --- параметры спроса -------------------------------------------------
    def exp_draws(self, wid, day):
        """Ожидаемое число позиций отгрузки на складе за день (для расчёта точки заказа)."""
        key = (wid, day.year, day.month)
        v = self._draws_cache.get(key)
        if v is None:
            v = self.rate * self.w.whf[wid] * AVG_DOW * trend(day) * self.w.season[(wid, day.month - 1)] * 4.0
            self._draws_cache[key] = v
        return v

    def demand(self, wid, pid, day):
        w = self.w
        cum = w.cum_w[(wid, day.month - 1)]
        tot = cum[-1] if cum else 1.0
        p = w.products[pid]
        return self.exp_draws(wid, day) * (p.w * p.prof[day.month - 1] / tot) * p.qs * 1.15

    def reorder_point(self, wid, pid, day, lead):
        p = self.w.products[pid]
        return p.min_stock + math.ceil(self.demand(wid, pid, day) * (lead + 1))

    # --- цены -------------------------------------------------------------
    def price(self, pid, day, purchase):
        p = self.w.products[pid]
        base = p.purchase if purchase else p.sale
        months = (self.anchor - day).days / 30.4
        f = 1.012 ** (-months) if months > 0 else 1.0
        noise = 1 + 0.04 * (u("pn", pid, day.year, day.month) - 0.5)
        return round(base * f * noise, 2)

    # --- заказы -----------------------------------------------------------
    def place_order(self, day, wid, pid, lead_override=None):
        w, rng = self.w, self.rng
        sups = w.top2.get(pid) or []
        if not sups:
            return
        sid = sups[1] if (len(sups) > 1 and rng.random() < 0.15) else sups[0]
        lead = lead_override if lead_override is not None else max(1, w.suppliers[sid][0] + rng.randint(-1, 2))
        arrive = day + timedelta(days=lead)
        if arrive > self.last_day:
            return
        rp = self.reorder_point(wid, pid, day, lead)
        target = rp + math.ceil(self.demand(wid, pid, day) * self.CYCLE_DAYS)
        qty = max(target - w.stock.get((wid, pid), 0), w.products[pid].qs)
        if qty <= 0:
            return
        self.pending[arrive][wid][sid].append((pid, int(qty)))
        self.pending_pairs.add((wid, pid))

    # --- основной цикл ----------------------------------------------------
    def run(self, start_day, n_days, opening):
        w, rng, sink = self.w, self.rng, self.sink
        self.last_day = start_day + timedelta(days=n_days - 1)
        self.pending = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        self.pending_pairs = set()
        # стартовые заказы
        for wid in w.wh:
            for pid in w.active_pairs[wid]:
                st = w.stock.get((wid, pid), 0)
                if opening:
                    self.place_order(start_day, wid, pid, lead_override=0)
                else:
                    lead = w.suppliers[w.top2[pid][0]][0] if w.top2.get(pid) else 7
                    if st < self.reorder_point(wid, pid, start_day, lead):
                        self.place_order(start_day - timedelta(days=1), wid, pid)
        for i in range(n_days):
            day = start_day + timedelta(days=i)
            self._receipts(day)
            touched = self._shipments(day)
            for wid, pid in sorted(touched):
                if (wid, pid) in self.pending_pairs or not w.products[pid].active or not w.top2.get(pid):
                    continue
                lead = w.suppliers[w.top2[pid][0]][0]
                if w.stock.get((wid, pid), 0) < self.reorder_point(wid, pid, day, lead):
                    self.place_order(day, wid, pid)
            self.pending.pop(day, None)
            sink.end_of_day()
        sink.finish()

    def _dt(self, day, h0, secs):
        return datetime(day.year, day.month, day.day, h0, 0, 0, tzinfo=TZ) + timedelta(seconds=self.rng.randrange(secs))

    def _receipts(self, day):
        w, rng, sink = self.w, self.rng, self.sink
        for wid, by_sup in self.pending.get(day, {}).items():
            for sid, items in by_sup.items():
                for k in range(0, len(items), 25):
                    chunk = items[k:k + 25]
                    rid = w.next_receipt
                    w.next_receipt += 1
                    dt = self._dt(day, 7, 4 * 3600)
                    sink.add("receipt", (rid, f"RC-{rid:08d}", sid, wid, dt, "POSTED", dt, dt))
                    for pid, qty in chunk:
                        iid = w.next_receipt_item
                        w.next_receipt_item += 1
                        price = round(self.price(pid, day, True) * w.sup_factor[sid], 2)
                        sink.add("receipt_item", (iid, rid, pid, qty, price, dt, dt))
                        sink.add("movement", (w.next_movement, dt, MT_RECEIPT, pid, wid, qty, price, sid, None, iid, None, dt, dt))
                        w.next_movement += 1
                        w.stock[(wid, pid)] = w.stock.get((wid, pid), 0) + qty
                        self.pending_pairs.discard((wid, pid))

    def _shipments(self, day):
        w, rng, sink = self.w, self.rng, self.sink
        touched = set()
        if not w.cust_ids:
            return touched
        for wid in w.wh:
            pids = w.pairs[wid]
            if not pids:
                continue
            lam = self.rate * w.whf[wid] * DOW[day.weekday()] * trend(day) * w.season[(wid, day.month - 1)]
            n = max(0, round(rng.gauss(lam, math.sqrt(lam + 0.01))))
            cum = w.cum_w[(wid, day.month - 1)]
            for _ in range(n):
                k = 1 + min(14, int(rng.expovariate(1 / 3.0)))
                picks = sorted(set(rng.choices(pids, cum_weights=cum, k=k)))
                items = []
                for pid in picks:
                    s = w.stock.get((wid, pid), 0)
                    if s <= 0:
                        continue
                    desired = max(1, round(w.products[pid].qs * rng.lognormvariate(0, 0.6)))
                    items.append((pid, min(desired, s)))
                if not items:
                    continue
                cid = rng.choices(w.cust_ids, cum_weights=w.cust_cw, k=1)[0]
                sid_ = w.next_shipment
                w.next_shipment += 1
                dt = self._dt(day, 11, 9 * 3600)
                sink.add("shipment", (sid_, f"SH-{sid_:08d}", cid, wid, dt, "POSTED", dt, dt))
                disc = w.cust_disc[cid]
                for pid, qty in items:
                    iid = w.next_shipment_item
                    w.next_shipment_item += 1
                    price = round(self.price(pid, day, False) * disc, 2)
                    sink.add("shipment_item", (iid, sid_, pid, qty, price, dt, dt))
                    sink.add("movement", (w.next_movement, dt, MT_SHIPMENT, pid, wid, qty, price, None, cid, None, iid, dt, dt))
                    w.next_movement += 1
                    w.stock[(wid, pid)] -= qty
                    touched.add((wid, pid))
        return touched


# --------------------------------------------------------------------------
# Справочники: создание и изменение
# --------------------------------------------------------------------------

def insert_dims(conn, n_wh, n_sup, n_cus, n_prod):
    cur = conn.cursor()
    child_ids = {}
    cid = 0
    for parent, kids in CATEGORY_TREE:
        cid += 1
        parent_id = cid
        cur.execute("INSERT INTO category (category_id, parent_category_id, name) VALUES (%s, NULL, %s)", (cid, parent))
        for child, *_ in kids:
            cid += 1
            cur.execute("INSERT INTO category (category_id, parent_category_id, name) VALUES (%s, %s, %s)",
                        (cid, parent_id, child))
            child_ids[child] = cid
    for i in range(n_wh):
        code, name, city = WAREHOUSES[i]
        cur.execute("INSERT INTO warehouse (warehouse_id, code, name, city) VALUES (%s, %s, %s, %s)", (i + 1, code, name, city))
    cur.executemany("INSERT INTO supplier (supplier_id, name, inn, city, lead_time_days, is_active) "
                    "VALUES (%s, %s, %s, %s, %s, %s)", [supplier_row(i) for i in range(1, n_sup + 1)])
    cur.executemany("INSERT INTO customer (customer_id, name, inn, city, is_active) VALUES (%s, %s, %s, %s, %s)",
                    [customer_row(i) for i in range(1, n_cus + 1)])
    cur.executemany("INSERT INTO product (product_id, sku, name, category_id, unit, purchase_price, sale_price, "
                    "min_stock_qty, is_active) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    [product_row(i, child_ids) for i in range(1, n_prod + 1)])


def add_new_entities(conn, n_prod, n_sup, n_cus):
    cur = conn.cursor()
    child_ids = {n: i for i, n in conn.execute("SELECT category_id, name FROM category")}
    for table, col, fn, n, cols in [
        ("supplier", "supplier_id", supplier_row, n_sup,
         "supplier_id, name, inn, city, lead_time_days, is_active"),
        ("customer", "customer_id", customer_row, n_cus, "customer_id, name, inn, city, is_active"),
    ]:
        start = conn.execute(f"SELECT coalesce(max({col}), 0) FROM {table}").fetchone()[0]
        rows = [fn(start + i) for i in range(1, n + 1)]
        cur.executemany(f"INSERT INTO {table} ({cols}) VALUES ({', '.join(['%s'] * len(rows[0]))})", rows) if rows else None
    start = conn.execute("SELECT coalesce(max(product_id), 0) FROM product").fetchone()[0]
    rows = [product_row(start + i, child_ids) for i in range(1, n_prod + 1)]
    if rows:
        cur.executemany("INSERT INTO product (product_id, sku, name, category_id, unit, purchase_price, sale_price, "
                        "min_stock_qty, is_active) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", rows)
    return n_prod, n_sup, n_cus


def apply_updates(conn, rng, pct, corrections):
    """Изменяет часть существующих данных: цены и атрибуты товаров, поставщиков, покупателей, цены в документах."""
    cur = conn.cursor()
    stats = defaultdict(int)
    prods = conn.execute("SELECT product_id, category_id, name, purchase_price, sale_price, min_stock_qty, is_active "
                         "FROM product WHERE is_active ORDER BY 1").fetchall()
    cats = {cid: parent for cid, parent in conn.execute("SELECT category_id, parent_category_id FROM category")}
    kids = defaultdict(list)
    for cid, parent in cats.items():
        if parent:
            kids[parent].append(cid)
    for pid, cat, name, pp, sp, ms, _ in rng.sample(prods, min(len(prods), max(1, round(len(prods) * pct)))):
        f = 1 + rng.uniform(-0.08, 0.15)
        new_sale = max(1.0, round(float(sp) * f, 2))
        new_purchase = max(0.5, round(float(pp) * f * rng.uniform(0.98, 1.02), 2))
        new_name, new_cat, new_ms, active = name, cat, ms, True
        x = rng.random()
        if x < 0.08:
            new_name = name.rsplit(" ", 1)[0] + f" {rng.choice('ABCDEFGHKMNPRSTX')}{rng.randint(10, 999)}"
            stats["product_renamed"] += 1
        elif x < 0.14:
            sibs = [c for c in kids.get(cats.get(cat), []) if c != cat]
            if sibs:
                new_cat = rng.choice(sibs)
                stats["product_category_changed"] += 1
        elif x < 0.24:
            new_ms = max(1, round(float(ms) * rng.uniform(0.8, 1.25)))
            stats["product_min_stock_changed"] += 1
        elif x < 0.27:
            active = False
            stats["product_discontinued"] += 1
        cur.execute("UPDATE product SET name=%s, category_id=%s, purchase_price=%s, sale_price=%s, min_stock_qty=%s, "
                    "is_active=%s WHERE product_id=%s", (new_name, new_cat, new_purchase, new_sale, new_ms, active, pid))
        stats["product_price_changed"] += 1
    sups = conn.execute("SELECT supplier_id, lead_time_days, city, is_active FROM supplier ORDER BY 1").fetchall()
    n_active = sum(1 for s in sups if s[3])
    for sid, lead, city, act in rng.sample(sups, min(len(sups), max(1, round(len(sups) * pct * 2)))):
        x = rng.random()
        if x < 0.6:
            cur.execute("UPDATE supplier SET lead_time_days=%s WHERE supplier_id=%s",
                        (max(1, min(30, lead + rng.choice([-2, -1, 1, 2, 3]))), sid))
            stats["supplier_lead_time_changed"] += 1
        elif x < 0.85:
            cur.execute("UPDATE supplier SET city=%s WHERE supplier_id=%s", (rng.choice(CITIES), sid))
            stats["supplier_city_changed"] += 1
        elif act and n_active > 0.7 * len(sups):
            cur.execute("UPDATE supplier SET is_active=false WHERE supplier_id=%s", (sid,))
            n_active -= 1
            stats["supplier_deactivated"] += 1
    custs = conn.execute("SELECT customer_id, is_active FROM customer ORDER BY 1").fetchall()
    for cid, act in rng.sample(custs, min(len(custs), max(1, round(len(custs) * pct)))):
        if rng.random() < 0.8:
            cur.execute("UPDATE customer SET city=%s WHERE customer_id=%s", (rng.choice(CITIES), cid))
            stats["customer_city_changed"] += 1
        elif act:
            cur.execute("UPDATE customer SET is_active=false WHERE customer_id=%s", (cid,))
            stats["customer_deactivated"] += 1
    # корректировка цены в уже проведённых документах (позиция документа + движение)
    if corrections:
        r = rng.randrange(97)
        rows = conn.execute(
            "SELECT movement_id, receipt_item_id, shipment_item_id, unit_price FROM movement "
            "WHERE movement_dt >= (SELECT max(movement_dt) - interval '14 days' FROM movement "
            "WHERE movement_dt BETWEEN '2000-01-01' AND now()) AND movement_dt <= now() "
            "AND unit_price IS NOT NULL AND movement_id %% 97 = %s ORDER BY movement_id LIMIT %s", (r, corrections)).fetchall()
        for mid, rid, sid_, price in rows:
            newp = round(float(price) * rng.uniform(0.9, 1.1), 2)
            cur.execute("UPDATE movement SET unit_price=%s WHERE movement_id=%s", (newp, mid))
            if rid:
                cur.execute("UPDATE receipt_item SET unit_price=%s WHERE receipt_item_id=%s", (newp, rid))
            else:
                cur.execute("UPDATE shipment_item SET unit_price=%s WHERE shipment_item_id=%s", (newp, sid_))
            stats["movement_price_corrected"] += 1
    return dict(stats)


# --------------------------------------------------------------------------
# Заведомо некорректные данные
# --------------------------------------------------------------------------

BAD_KINDS = ["negative_qty", "zero_qty", "null_price", "negative_price", "future_date", "ancient_date",
             "oversell", "mismatch_qty", "mismatch_product", "mismatch_warehouse", "duplicate_doc"]


def inject_bad_rows(conn, world, rng, n, day, log_path):
    """Вставляет n «грязных» движений. Документы-основания остаются корректными, портится журнал движений:
    так в источнике появляются ошибки, которые обязан поймать контроль качества (Data Quality) в ETL."""
    cur = conn.cursor()
    now = datetime.now(TZ)
    log = []
    pairs = [(w, p) for w in world.wh for p in world.active_pairs[w] if world.top2.get(p)]
    n_wh = len(world.wh)

    def new_receipt(pid, wid, qty, dt):
        sid = world.top2[pid][0]
        rid, iid = world.next_receipt, world.next_receipt_item
        world.next_receipt += 1
        world.next_receipt_item += 1
        price = round(world.products[pid].purchase, 2)
        cur.execute("INSERT INTO receipt (receipt_id, doc_number, supplier_id, warehouse_id, receipt_dt, status) "
                    "VALUES (%s, %s, %s, %s, %s, 'POSTED')", (rid, f"RC-{rid:08d}", sid, wid, dt))
        cur.execute("INSERT INTO receipt_item (receipt_item_id, receipt_id, product_id, quantity, unit_price) "
                    "VALUES (%s, %s, %s, %s, %s)", (iid, rid, pid, qty, price))
        return rid, iid, sid, price

    def new_shipment(pid, wid, qty, dt):
        cid = rng.choice(world.cust_ids)
        sid_, iid = world.next_shipment, world.next_shipment_item
        world.next_shipment += 1
        world.next_shipment_item += 1
        price = round(world.products[pid].sale, 2)
        cur.execute("INSERT INTO shipment (shipment_id, doc_number, customer_id, warehouse_id, shipment_dt, status) "
                    "VALUES (%s, %s, %s, %s, %s, 'POSTED')", (sid_, f"SH-{sid_:08d}", cid, wid, dt))
        cur.execute("INSERT INTO shipment_item (shipment_item_id, shipment_id, product_id, quantity, unit_price) "
                    "VALUES (%s, %s, %s, %s, %s)", (iid, sid_, pid, qty, price))
        return sid_, iid, cid, price

    def movement(mt, dt, pid, wid, qty, price, sup, cus, r_item, s_item):
        mid = world.next_movement
        world.next_movement += 1
        cur.execute("INSERT INTO movement (movement_id, movement_dt, movement_type_id, product_id, warehouse_id, "
                    "quantity, unit_price, supplier_id, customer_id, receipt_item_id, shipment_item_id) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (mid, dt, mt, pid, wid, qty, price, sup, cus, r_item, s_item))
        return mid

    for i in range(n):
        kind = BAD_KINDS[i % len(BAD_KINDS)]
        wid, pid = rng.choice(pairs)
        dt = datetime(day.year, day.month, day.day, 12, 0, 0, tzinfo=TZ) + timedelta(seconds=rng.randrange(3600))
        qty = rng.randint(1, 20)
        use_ship = kind in ("oversell",) or (kind in ("negative_qty", "zero_qty", "negative_price") and i % 2)
        if kind == "duplicate_doc":
            src = cur.execute("SELECT r.receipt_id, r.supplier_id, r.warehouse_id, r.receipt_dt, i.product_id, i.quantity, "
                              "i.unit_price FROM receipt r JOIN receipt_item i USING (receipt_id) "
                              "WHERE r.receipt_dt >= %s ORDER BY r.receipt_id LIMIT 1 OFFSET %s",
                              (dt - timedelta(days=7), rng.randrange(20))).fetchone()
            if not src:
                continue
            _, sup, wid, rdt, pid, q, price = src
            rid, iid = world.next_receipt, world.next_receipt_item
            world.next_receipt += 1
            world.next_receipt_item += 1
            cur.execute("INSERT INTO receipt (receipt_id, doc_number, supplier_id, warehouse_id, receipt_dt, status) "
                        "VALUES (%s, %s, %s, %s, %s, 'POSTED')", (rid, f"RC-{rid:08d}", sup, wid, rdt))
            cur.execute("INSERT INTO receipt_item (receipt_item_id, receipt_id, product_id, quantity, unit_price) "
                        "VALUES (%s, %s, %s, %s, %s)", (iid, rid, pid, q, price))
            mid = movement(MT_RECEIPT, rdt, pid, wid, q, price, sup, None, iid, None)
            log.append((kind, mid, f"receipt_id={rid}", "полная копия существующего поступления с другим номером"))
            continue
        if use_ship:
            stock = cur.execute("SELECT coalesce(quantity, 0) FROM stock_balance WHERE warehouse_id=%s AND product_id=%s",
                                (wid, pid)).fetchone()
            if kind == "oversell":
                qty = int(stock[0] if stock else 0) + rng.randint(30, 80)
            ref, iid, cus, price = new_shipment(pid, wid, qty, dt)
            mt, sup, r_item, s_item = MT_SHIPMENT, None, None, iid
            doc_ref = f"shipment_id={ref}"
        else:
            ref, iid, sup, price = new_receipt(pid, wid, qty, dt)
            mt, cus, r_item, s_item = MT_RECEIPT, None, iid, None
            doc_ref = f"receipt_id={ref}"
        m_dt, m_qty, m_price, m_pid, m_wid, note = dt, qty, price, pid, wid, ""
        if kind == "negative_qty":
            m_qty, note = -qty, "отрицательное количество"
        elif kind == "zero_qty":
            m_qty, note = 0, "нулевое количество"
        elif kind == "null_price":
            m_price, note = None, "пропущена цена"
        elif kind == "negative_price":
            m_price, note = -price, "отрицательная цена"
        elif kind == "future_date":
            m_dt, note = now + timedelta(days=15), "дата движения в будущем"
        elif kind == "ancient_date":
            m_dt, note = datetime(1970, 1, 1, tzinfo=TZ), "дата движения 1970 года"
        elif kind == "oversell":
            note = "отгрузка больше остатка на складе"
        elif kind == "mismatch_qty":
            m_qty, note = qty * 10, "количество движения не совпадает с позицией документа"
        elif kind == "mismatch_product":
            m_pid = rng.choice([p for p in world.products if p != pid])
            note = "товар движения не совпадает с позицией документа"
        elif kind == "mismatch_warehouse":
            m_wid = rng.choice([w for w in world.wh if w != wid]) if n_wh > 1 else wid
            note = "склад движения не совпадает со складом документа"
        mid = movement(mt, m_dt, m_pid, m_wid, m_qty, m_price, sup, cus, r_item, s_item)
        log.append((kind, mid, doc_ref, note))
    with open(log_path, "w", newline="", encoding="utf-8") as f:
        wr = csv.writer(f)
        wr.writerow(["kind", "movement_id", "document", "description"])
        wr.writerows(log)
    return len(log)


# --------------------------------------------------------------------------
# Проверки согласованности
# --------------------------------------------------------------------------

CHECKS = [
    ("движений без позиции документа или с расхождением количества/товара/склада/цены (ожидается 0 для чистых данных)",
     """SELECT count(*) FROM movement m
          LEFT JOIN receipt_item ri ON ri.receipt_item_id = m.receipt_item_id
          LEFT JOIN receipt r ON r.receipt_id = ri.receipt_id
          LEFT JOIN shipment_item si ON si.shipment_item_id = m.shipment_item_id
          LEFT JOIN shipment s ON s.shipment_id = si.shipment_id
         WHERE m.quantity <> coalesce(ri.quantity, si.quantity)
            OR m.product_id <> coalesce(ri.product_id, si.product_id)
            OR m.warehouse_id <> coalesce(r.warehouse_id, s.warehouse_id)
            OR m.movement_dt <> coalesce(r.receipt_dt, s.shipment_dt)
            OR m.unit_price IS DISTINCT FROM coalesce(ri.unit_price, si.unit_price)"""),
    ("позиций документов без движения (ожидается 0)",
     """SELECT (SELECT count(*) FROM receipt_item ri WHERE NOT EXISTS
                (SELECT 1 FROM movement m WHERE m.receipt_item_id = ri.receipt_item_id))
           + (SELECT count(*) FROM shipment_item si WHERE NOT EXISTS
                (SELECT 1 FROM movement m WHERE m.shipment_item_id = si.shipment_item_id))"""),
    ("stock_balance расходится с суммой движений (ожидается 0)",
     """SELECT count(*) FROM (
          SELECT warehouse_id, product_id, sum(quantity * direction) AS q
            FROM movement JOIN movement_type USING (movement_type_id) GROUP BY 1, 2) a
          FULL JOIN stock_balance b USING (warehouse_id, product_id)
         WHERE coalesce(a.q, 0) <> coalesce(b.quantity, 0)"""),
    ("пар склад×товар с отрицательным остатком (0 для чистых данных; после --bad-rows возможны)",
     "SELECT count(*) FROM stock_balance WHERE quantity < 0"),
    ("движений с количеством <= 0, ценой NULL/<0 или датой вне 2000…сегодня (0 для чистых данных)",
     """SELECT count(*) FROM movement WHERE quantity <= 0 OR unit_price IS NULL OR unit_price < 0
          OR movement_dt < '2000-01-01' OR movement_dt > now()"""),
]


def verify(conn):
    print("\n== Проверка согласованности источника ==")
    for title, sql in CHECKS:
        print(f"  {conn.execute(sql).fetchone()[0]:>8}  {title}")
    print("\n== Объёмы ==")
    for t in ["category", "product", "supplier", "customer", "warehouse", "receipt", "receipt_item", "shipment",
              "shipment_item", "movement", "stock_balance"]:
        print(f"  {t:<14}{conn.execute(f'SELECT count(*) FROM {t}').fetchone()[0]:>10}")
    row = conn.execute("SELECT min(movement_dt), max(movement_dt) FROM movement WHERE movement_dt >= '2000-01-01' "
                       "AND movement_dt <= now()").fetchone()
    print(f"  период движений: {row[0]} … {row[1]}")


# --------------------------------------------------------------------------
# Команды
# --------------------------------------------------------------------------

def reset_sequences(conn):
    for t, col in [("category", "category_id"), ("supplier", "supplier_id"), ("customer", "customer_id"),
                   ("warehouse", "warehouse_id"), ("product", "product_id"), ("receipt", "receipt_id"),
                   ("receipt_item", "receipt_item_id"), ("shipment", "shipment_id"),
                   ("shipment_item", "shipment_item_id"), ("movement", "movement_id")]:
        conn.execute(f"SELECT setval(pg_get_serial_sequence('{SCHEMA}.{t}', '{col}'), "
                     f"greatest((SELECT coalesce(max({col}), 1) FROM {t}), 1))")


def connect(dsn):
    conn = psycopg.connect(dsn)
    conn.execute(f"SET search_path = {SCHEMA}, public")
    return conn


def set_sim_clock(conn, ts):
    """Модельные часы источника на время текущей транзакции (читаются функцией wh.fn_now())."""
    conn.execute("SELECT set_config('wh.sim_now', %s, true)", (ts.isoformat(),))


def calibrate(world, start_day, n_days, target, rate0, opening, price_anchor, seed_tag):
    """Подбирает базовую интенсивность (документов отгрузки на склад в день), чтобы получить ~target движений."""
    rate = rate0
    for it in range(3):
        w = World_copy(world)
        sink = CountSink()
        Simulator(w, random.Random(f"{seed_tag}:cal"), sink, rate, price_anchor).run(start_day, n_days, opening)
        got = sink.n["movement"]
        print(f"  калибровка {it + 1}: rate={rate:.3f} → {got} движений (цель {target})")
        if abs(got - target) / target < 0.03:
            break
        rate *= target / max(got, 1)
    return rate


def World_copy(world):
    import copy
    w = copy.copy(world)
    w.stock = dict(world.stock)
    return w


def cmd_init(a):
    t0 = time.time()
    conn = connect(a.dsn)
    if a.apply_ddl:
        conn.execute(open(a.apply_ddl, encoding="utf-8").read())
        conn.commit()
        conn.execute(f"SET search_path = {SCHEMA}, public")
    if conn.execute("SELECT count(*) FROM product").fetchone()[0]:
        sys.exit("База не пуста. Запустите с --apply-ddl <файл DDL>, чтобы пересоздать схему.")
    if not 1 <= a.warehouses <= len(WAREHOUSES):
        sys.exit(f"--warehouses: от 1 до {len(WAREHOUSES)}")
    n_days = int(a.years * 365)
    end_day = a.end_date or (date.today() - timedelta(days=a.reserve_days))
    start_day = end_day - timedelta(days=n_days - 1)
    print(f"Период истории: {start_day} … {end_day} ({n_days} дн.), seed={a.seed}")
    set_sim_clock(conn, datetime(start_day.year, start_day.month, start_day.day, 0, 0, tzinfo=TZ))
    insert_dims(conn, a.warehouses, a.suppliers, a.customers, a.products)
    conn.execute("ALTER TABLE movement DISABLE TRIGGER trg_movement_balance")
    world = World(conn)
    rate0 = a.movements / (n_days * a.warehouses * 4.0 * 1.4 * AVG_DOW * trend(start_day + timedelta(days=n_days // 2)))
    rate = a.ship_rate or (rate0 if a.no_calibrate else
                           calibrate(world, start_day, n_days, a.movements, rate0, True, end_day, a.seed))
    sink = PgSink(conn)
    sim = Simulator(world, random.Random(f"{a.seed}:init"), sink, rate, end_day)
    sim.run(start_day, n_days, opening=True)
    print("  записано:", dict(sink.n))
    conn.execute("INSERT INTO stock_balance (warehouse_id, product_id, quantity, created_at, modified_at) "
                 "SELECT m.warehouse_id, m.product_id, sum(m.quantity * t.direction), "
                 "min(m.created_at), max(m.created_at) "
                 "FROM movement m JOIN movement_type t USING (movement_type_id) GROUP BY 1, 2")
    conn.execute("ALTER TABLE movement ENABLE TRIGGER trg_movement_balance")
    reset_sequences(conn)
    conn.commit()
    conn.autocommit = True
    conn.execute("ANALYZE")
    verify(conn)
    print(f"\nГотово за {time.time() - t0:.1f} с. rate={rate:.3f}")


def cmd_increment(a):
    t0 = time.time()
    conn = connect(a.dsn)
    last = conn.execute("SELECT max(movement_dt AT TIME ZONE 'Europe/Moscow')::date FROM movement "
                        "WHERE movement_dt <= now()").fetchone()[0]
    if last is None:
        sys.exit("В журнале движений нет данных. Сначала выполните init.")
    start_day = last + timedelta(days=1)
    n_days = a.days
    today = datetime.now(TZ).date()
    if not a.allow_future:
        n_days = min(n_days, (today - start_day).days)      # только до вчерашнего дня включительно
        if n_days <= 0:
            sys.exit(f"История уже доходит до {last}; дат в будущем генератор не создаёт. "
                     f"Добавьте --allow-future, если это допустимо.")
    print(f"Новая порция: {start_day} … {start_day + timedelta(days=n_days - 1)} ({n_days} дн.)")
    rng = random.Random(f"{a.seed}:inc:{last}")
    # изменения справочников происходят утром первого дня порции — до первых документов (07:00)
    set_sim_clock(conn, datetime(start_day.year, start_day.month, start_day.day, 6, 0, tzinfo=TZ))
    stats = {}
    if not a.no_updates:
        stats = apply_updates(conn, rng, a.update_pct, a.corrections)
    n_prod = a.new_products if a.new_products is not None else max(1, round(conn.execute("SELECT count(*) FROM product").fetchone()[0] * 0.01))
    n_sup = a.new_suppliers if a.new_suppliers is not None else 1
    n_cus = a.new_customers if a.new_customers is not None else 3
    add_new_entities(conn, n_prod, n_sup, n_cus)
    stats.update(new_products=n_prod, new_suppliers=n_sup, new_customers=n_cus)
    world = World(conn)
    # интенсивность оцениваем по последним 28 дням, чтобы не хранить состояние генератора
    docs28, wh_n = conn.execute(
        "SELECT count(*), count(DISTINCT warehouse_id) FROM shipment WHERE shipment_dt > %s",
        (datetime(last.year, last.month, last.day, tzinfo=TZ) - timedelta(days=28),)).fetchone()
    fsum = sum(world.whf[w_] * DOW[(last - timedelta(days=d)).weekday()] * trend(last - timedelta(days=d))
               * world.season[(w_, (last - timedelta(days=d)).month - 1)]
               for d in range(28) for w_ in world.wh)
    rate = a.ship_rate or (docs28 / fsum * 1.08 if fsum else 1.0)
    sink = PgSink(conn)
    Simulator(world, rng, sink, rate, start_day).run(start_day, n_days, opening=False)
    stats.update({f"rows_{k}": v for k, v in sink.n.items()})
    if a.bad_rows:
        log = a.bad_log or f"bad_rows_{start_day}.csv"
        end_day_ = start_day + timedelta(days=n_days - 1)
        set_sim_clock(conn, datetime(end_day_.year, end_day_.month, end_day_.day, 12, 0, tzinfo=TZ))
        k = inject_bad_rows(conn, world, rng, a.bad_rows, start_day + timedelta(days=n_days - 1), log)
        stats["bad_rows_injected"] = k
        print(f"  журнал некорректных строк: {log}")
    conn.commit()
    reset_sequences(conn)
    conn.commit()
    print("  итоги:", stats)
    verify(conn)
    print(f"\nГотово за {time.time() - t0:.1f} с. rate≈{rate:.3f}")


def cmd_verify(a):
    conn = connect(a.dsn)
    verify(conn)


def main():
    global _SEED
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dsn", default=os.environ.get("WAREHOUSE_DSN", DEFAULT_DSN))
    ap.add_argument("--seed", type=int, default=42)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("init", help="первичная генерация")
    p.add_argument("--apply-ddl", help="файл DDL: схема wh будет пересоздана")
    p.add_argument("--years", type=float, default=2.0, help="глубина истории, лет (1–3)")
    p.add_argument("--end-date", type=date.fromisoformat, help="последний день истории (по умолчанию сегодня − reserve-days)")
    p.add_argument("--reserve-days", type=int, default=30, help="сколько дней оставить до сегодняшней даты под инкременты")
    p.add_argument("--movements", type=int, default=600_000, help="целевое число строк в movement (приблизительно)")
    p.add_argument("--warehouses", type=int, default=5, help="1–8")
    p.add_argument("--suppliers", type=int, default=60)
    p.add_argument("--customers", type=int, default=400)
    p.add_argument("--products", type=int, default=2000)
    p.add_argument("--ship-rate", type=float, help="задать интенсивность вручную, минуя калибровку")
    p.add_argument("--no-calibrate", action="store_true")
    p.set_defaults(fn=cmd_init)

    p = sub.add_parser("increment", help="очередная порция событий")
    p.add_argument("--days", type=int, default=3, help="сколько дней событий добавить")
    p.add_argument("--allow-future", action="store_true", help="разрешить даты позже сегодняшней")
    p.add_argument("--update-pct", type=float, default=0.02, help="доля изменяемых товаров/покупателей (поставщиков — вдвое больше)")
    p.add_argument("--corrections", type=int, default=15, help="число исправлений цены в проведённых документах")
    p.add_argument("--no-updates", action="store_true", help="не менять существующие данные")
    p.add_argument("--new-products", type=int)
    p.add_argument("--new-suppliers", type=int)
    p.add_argument("--new-customers", type=int)
    p.add_argument("--bad-rows", type=int, default=0, help="сколько заведомо некорректных движений добавить")
    p.add_argument("--bad-log", help="CSV с перечнем внесённых ошибок")
    p.add_argument("--ship-rate", type=float)
    p.set_defaults(fn=cmd_increment)

    p = sub.add_parser("verify", help="проверка согласованности")
    p.set_defaults(fn=cmd_verify)

    a = ap.parse_args()
    _SEED = a.seed
    a.fn(a)


if __name__ == "__main__":
    main()
