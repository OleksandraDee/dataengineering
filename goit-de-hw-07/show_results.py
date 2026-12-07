import os
import sqlite3

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "olympic_dataset.db")

with sqlite3.connect(DB_PATH) as conn:
    rows = conn.execute("SELECT * FROM medal_counts ORDER BY id").fetchall()

print(f"{'id':<4}{'medal_type':<12}{'count':<8}created_at")
for r in rows:
    print(f"{r[0]:<4}{r[1]:<12}{r[2]:<8}{r[3]}")
    