# goit-de-hw-07 — Оркестрація: розгалуження, затримка й сенсор

Домашнє завдання до теми 7 курсу **Data Engineering** (Neoversity, AI & ML).

Робочий процес (DAG) із шести етапів: створення таблиці → випадковий вибір медалі → розгалуження на одне з трьох завдань підрахунку → затримка → сенсор, що перевіряє свіжість останнього запису.

> **Інструменти.** Умова дозволяє замість Airflow використати іншу технологію (наприклад, Prefect). За рекомендацією куратора дані взято локально з `ftp.goit.study` і завантажено в SQLite замість MySQL. Оркестрація — **Prefect 3** з локальним сервером і UI.

## Структура

```
goit-de-hw-07/
├── load_data.py          # CSV -> olympic_dataset.db (таблиця athlete_event_results)
├── medals_flow.py        # DAG (Prefect flow) з 6 етапів
├── show_results.py       # вивід таблиці medal_counts
├── screenshots/          # скриншоти виконання та Prefect UI
├── ДЗ7_Дембіцька_Олександра.docx   # звіт
└── README.md
```

`athlete_event_results.csv` та `olympic_dataset.db` не включені в репозиторій через розмір (див. `.gitignore`). CSV: https://ftp.goit.study/neoversity/athlete_event_results.csv

## Як запустити

```bash
pip install prefect pandas
python load_data.py                      # один раз
prefect server start                     # окремий термінал, UI: http://127.0.0.1:4200
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
python medals_flow.py 10                 # затримка 10 с -> сенсор проходить
python medals_flow.py 35                 # затримка 35 с -> сенсор падає
python show_results.py
```

## Етапи

| # | Задача | Що робить |
|---|---|---|
| 1 | `create_table` | `CREATE TABLE IF NOT EXISTS medal_counts (id AUTOINCREMENT PK, medal_type, count, created_at)` |
| 2 | `pick_medal` | `random.choice(["Bronze", "Silver", "Gold"])` |
| 3 | розгалуження | `if / elif / else` — запускається лише одна з трьох гілок |
| 4 | `calc_Bronze` / `calc_Silver` / `calc_Gold` | `COUNT(*)` записів з відповідною медаллю в `athlete_event_results` + запис у `medal_counts` разом із часом |
| 5 | `generate_delay` | `time.sleep(n)`; виконується лише після успішної гілки |
| 6 | `check_for_correctness` | сенсор: найновіший запис не старший за 30 с; повторні перевірки через `retries=3, retry_delay_seconds=5` |

## Відповідність Airflow → Prefect

| Airflow | Prefect |
|---|---|
| DAG | `@flow` |
| Task / Operator | `@task` |
| `BranchPythonOperator` | `if / elif / else` у flow |
| `trigger_rule="one_success"` | наступна задача виконується лише після успішної гілки |
| Sensor (poke + timeout) | `@task(retries=..., retry_delay_seconds=...)` |

## Результати

- Кількості збігаються з контрольними: **Bronze 14 939**, **Silver 14 676**, **Gold 15 072**.
- Затримка **10 с**: вік запису 11 с → сенсор **Completed**.
- Затримка **35 с**: вік запису 35 → 40 → 45 → 50 с → після 3 повторів сенсор **Failed** (демонстрація падіння).

Скриншоти та пояснення — у звіті `ДЗ7_Дембіцька_Олександра.docx`.
