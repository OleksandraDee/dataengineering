# goit-de-hw-04 — Apache Spark. Оптимізація та SparkUI

Домашнє завдання до теми 4 курсу **Data Engineering** (Neoversity, AI & ML).
Мета — запустити три варіанти однієї Spark-програми, проаналізувати кількість Jobs у SparkUI та зрозуміти, як на виконання впливає функція `cache()`.

## Структура

```
goit-de-hw-04/
├── nuek-vuh3.csv                      # датасет
├── part1.py                           # базова програма + where("count>2")
├── part2.py                           # + проміжний action collect()
├── part3.py                           # + cache() проміжного результату
├── screenshots/
│   ├── part1_jobs.png                 # SparkUI → Jobs, 5 Jobs
│   ├── part2_jobs.png                 # SparkUI → Jobs, 8 Jobs
│   └── part3_jobs.png                 # SparkUI → Jobs, 7 Jobs
├── ДЗ4_Дембіцька_Олександра.docx      # звіт зі скриншотами та поясненнями
└── README.md
```

## Як запустити

Потрібно: Python 3.12, Java 17, PySpark.

```bash
cd goit-de-hw-04
python part1.py
```

Коли в терміналі з'явиться `Press Enter to continue...5`, відкрийте SparkUI: <http://localhost:4040/jobs/>. Після перегляду натисніть Enter, щоб завершити програму. Аналогічно для `part2.py` і `part3.py`.

Середовище виконання: Windows, Spark 4.3.0, `local[*]`, `spark.sql.shuffle.partitions = 2`.

## Результати

| Частина | Що змінено | Jobs | Розклад |
|---|---|---|---|
| 1 | Базовий код + `where("count>2")` | **5** | 2 (читання CSV) + 3 (`collect`) |
| 2 | + проміжний `collect()` | **8** | 2 + 3 (перший `collect`) + 3 (другий `collect`) |
| 3 | + `cache()` проміжного результату | **7** | 2 + 4 (перший `collect` із заповненням кешу) + 1 (другий `collect` з кешу) |

### Звідки береться кількість Jobs

- **2 Jobs на читання CSV:** один читає перший рядок (`header`), другий проходить файл для визначення типів (`inferSchema`).
- **3 Jobs на кожен `collect()`:** у плані два shuffle — `repartition(2)` і `groupBy("unit_id")`. Adaptive Query Execution (AQE, увімкнений за замовчуванням зі Spark 3.2) виконує кожен shuffle як окремий Job, плюс фінальний Job повертає результат драйверу.

### Чому в частині 2 на 3 Jobs більше

Кожна action перераховує весь ланцюжок трансформацій від джерела. Spark не зберігає проміжні результати між action, а `where("count>2")` створює новий DataFrame. Тому другий `collect()` повторно виконує читання, обидва shuffle та агрегацію — ще 3 Jobs.

### Чому `cache()` зменшує кількість Jobs

`cache()` зберігає результат `groupBy().count()` у пам'яті під час першої action. Перший `collect()` коштує на 1 Job більше (заповнення кешу), але другий бере готові дані з пам'яті й виконує лише фільтр — 1 Job замість 3. `unpersist()` наприкінці звільняє пам'ять.

## Висновок

`cache()` доцільний, коли один проміжний DataFrame використовується кількома action: заповнення кешу коштує один додатковий Job, а кожне наступне використання значно дешевше, бо Spark не перераховує ланцюжок від джерела.
