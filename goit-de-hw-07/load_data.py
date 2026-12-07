"""Крок 1. Завантаження CSV у локальну базу SQLite (olympic_dataset.db)."""
import os
import sqlite3
import pandas as pd

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "athlete_event_results.csv")
DB_PATH = os.path.join(BASE_DIR, "olympic_dataset.db")

# utf-8-sig — бо на початку файлу є невидимий символ BOM
df = pd.read_csv(CSV_PATH, encoding="utf-8-sig")
print("Рядків у CSV:", len(df))

# Записуємо DataFrame як таблицю athlete_event_results у базу
with sqlite3.connect(DB_PATH) as conn:
    df.to_sql("athlete_event_results", conn, if_exists="replace", index=False)
    # Перевірка: скільки рядків з кожною медаллю
    print(conn.execute(
        "SELECT medal, COUNT(*) FROM athlete_event_results GROUP BY medal"
    ).fetchall())