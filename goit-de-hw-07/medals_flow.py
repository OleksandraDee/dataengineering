import os
import random
import sqlite3
import sys
import time
from datetime import datetime, timedelta

from prefect import flow, task

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "olympic_dataset.db")
RESULT_TABLE = "medal_counts"

# Затримка для завдання 5 (секунди) береться з командного рядка:
#   python medals_flow.py 10  -> сенсор проходить
#   python medals_flow.py 35  -> сенсор падає
DELAY_SECONDS = int(sys.argv[1]) if len(sys.argv) > 1 else 10


# Завдання 1. Створення таблиці
@task
def create_table():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {RESULT_TABLE} (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                medal_type TEXT,
                count INTEGER,
                created_at TIMESTAMP
            )
        """)
    print(f"Таблиця {RESULT_TABLE} готова")


# Завдання 2. Випадковий вибір медалі
@task
def pick_medal() -> str:
    medal = random.choice(["Bronze", "Silver", "Gold"])
    print(f"Обрано: {medal}")
    return medal


# Спільна логіка для завдань 4: порахувати медалі й записати результат
def count_and_insert(medal: str):
    with sqlite3.connect(DB_PATH) as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM athlete_event_results WHERE medal = ?", (medal,)
        ).fetchone()[0]
        created_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        conn.execute(
            f"INSERT INTO {RESULT_TABLE} (medal_type, count, created_at) VALUES (?, ?, ?)",
            (medal, count, created_at),
        )
    print(f"{medal}: {count} записів, збережено о {created_at}")


# Завдання 4.1–4.3. Три гілки
@task
def calc_Bronze():
    count_and_insert("Bronze")


@task
def calc_Silver():
    count_and_insert("Silver")


@task
def calc_Gold():
    count_and_insert("Gold")


# Завдання 5. Затримка
@task
def generate_delay(seconds: int):
    print(f"Затримка {seconds} с...")
    time.sleep(seconds)


# Завдання 6. Сенсор: найновіший запис не старший за 30 секунд.
# retries імітує "poke" сенсора Airflow: перевірка повторюється 3 рази з інтервалом 5 с
@task(retries=3, retry_delay_seconds=5)
def check_for_correctness():
    with sqlite3.connect(DB_PATH) as conn:
        last = conn.execute(f"SELECT MAX(created_at) FROM {RESULT_TABLE}").fetchone()[0]
    age = datetime.now() - datetime.strptime(last, "%Y-%m-%d %H:%M:%S")
    print(f"Найновіший запис: {last}, вік: {age.total_seconds():.0f} с")
    if age > timedelta(seconds=30):
        raise ValueError(f"Запис старший за 30 секунд ({age.total_seconds():.0f} с)")
    print("OK: запис свіжий")


@flow(name="oleksandra_d_medals_flow")
def medals_flow(delay_seconds: int = DELAY_SECONDS):
    create_table()
    medal = pick_medal()

    # Завдання 3. Розгалуження: запускається лише одна з трьох гілок
    if medal == "Bronze":
        calc_Bronze()
    elif medal == "Silver":
        calc_Silver()
    else:
        calc_Gold()

    # Завдання 5 запускається лише якщо гілка вище завершилась успішно
    generate_delay(delay_seconds)
    check_for_correctness()


if __name__ == "__main__":
    medals_flow()