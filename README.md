# Практическая работа. Модуль 4 (Итоговый проект)

**Студент:** Денис Захаров  
**Дисциплина:** ETL-процессы  
**Преподаватель:** Артём Озерков  




## Описание реализации по задачам

### Задание 1. Работа с Yandex DataTransfer

Реализован перенос исторических данных по звонкам из бессерверной БД YDB в бакет Object Storage `my-etl-bucket`.

1. **Создание таблицы в YDB (`create_table.yql`):**
```sql
CREATE TABLE transactions_v2 (
    call_id Utf8,
    call_time Datetime,
    client_id Utf8,
    region_code Utf8,
    campaign_type Utf8,
    call_status Utf8,
    client_response Utf8,
    duration_sec Int32,
    follow_up_required Bool,
    PRIMARY KEY (call_id)
);
```

2. **Скрипт генерации данных (`generate_task1.py`):**
```python
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

n_rows = 350000
start_date = datetime(2026, 5, 1)

data = {
    'call_id': [f"call_20260501_{i:06d}" for i in range(n_rows)],
    'call_time': [(start_date + timedelta(seconds=np.random.randint(0, 86400))).strftime('%Y-%m-%d %H:%M:%S') for _ in range(n_rows)],
    'client_id': [f"client_{np.random.randint(1000, 9999)}" for _ in range(n_rows)],
    'region_code': [np.random.choice(['DE-HE', 'FR-IDF', 'GB-LND', 'RU-MOW', 'US-CA']) for _ in range(n_rows)],
    'campaign_type': [np.random.choice(['credit_card_offer', 'loan_offer', 'mortgage_promo', 'insurance_upgrade']) for _ in range(n_rows)],
    'call_status': [np.random.choice(['answered', 'no_answer', 'busy', 'failed']) for _ in range(n_rows)],
    'client_response': [np.random.choice(['interested', 'not_interested', 'think_about_it', 'refused']) for _ in range(n_rows)],
    'duration_sec': np.random.randint(10, 600, size=n_rows),
    'follow_up_required': np.random.choice([True, False], size=n_rows, p=[0.3, 0.7])
}

df = pd.DataFrame(data)
df.to_csv('transactions_v2.csv', index=False)
```

3. **Импорт данных в YDB через SDK (`import_to_ydb.py`):**
```python
import os
import ydb
import pandas as pd
import numpy as np

df = pd.read_csv('transactions_v2.csv')
df['call_time'] = pd.to_datetime(df['call_time']).astype(np.int64) // 10**9
df['duration_sec'] = df['duration_sec'].astype(np.int32)
df['follow_up_required'] = df['follow_up_required'].astype(bool)

endpoint = 'grpcs://ydb.serverless.yandexcloud.net:2135'
database = '/ru-central1/b1gpo2521i75n3nvg9jk/etnmm6cfhcmh8m5nhtfn'
token = os.environ.get('YDB_ACCESS_TOKEN_CREDENTIALS')

driver_config = ydb.DriverConfig(
    endpoint, 
    database,
    credentials=ydb.credentials.AuthTokenCredentials(token),
    root_certificates=ydb.load_ydb_root_certificate(),
)

with ydb.Driver(driver_config) as driver:
    driver.wait(timeout=15)
    rows = df.to_dict(orient='records')
    driver.table_client.bulk_upsert(
        database + "/transactions_v2",
        rows,
        ydb.BulkUpsertColumns()
        .add_column("call_id", ydb.PrimitiveType.Utf8)
        .add_column("call_time", ydb.PrimitiveType.Datetime)
        .add_column("client_id", ydb.PrimitiveType.Utf8)
        .add_column("region_code", ydb.PrimitiveType.Utf8)
        .add_column("campaign_type", ydb.PrimitiveType.Utf8)
        .add_column("call_status", ydb.PrimitiveType.Utf8)
        .add_column("client_response", ydb.PrimitiveType.Utf8)
        .add_column("duration_sec", ydb.PrimitiveType.Int32)
        .add_column("follow_up_required", ydb.PrimitiveType.Bool)
    )
```

4. **Трансфер:** Создан трансфер Snapshot-типа в сервисе Yandex Data Transfer. Приемник настроен на бакет S3 с выходным форматом сериализации CSV. Данные выгрузились успешно.

---

### Задание 2. Автоматизация работы с Yandex Data Processing при помощи Apache Airflow

Организован автоматический процесс обработки плоской таблицы заявок объемом более 50 Мб на временном (transient) кластере Dataproc.

1. **Скрипт генерации данных по заявкам (`generate_task2.py`):**
```python
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

n_rows = 400000
start_date = datetime(2026, 5, 1)

data = {
    'application_id': [f"app_20260501_{i:06d}" for i in range(n_rows)],
    'event_time': [(start_date + timedelta(seconds=np.random.randint(0, 86400))).strftime('%Y-%m-%d %H:%M:%S') for _ in range(n_rows)],
    'customer_id': [f"cust_{np.random.randint(10000, 99999)}" for _ in range(n_rows)],
    'region_code': [np.random.choice(['DE-HE', 'FR-IDF', 'GB-LND', 'RU-MOW', 'US-CA']) for _ in range(n_rows)],
    'product_type': [np.random.choice(['cash_loan', 'car_loan', 'mortgage', 'credit_limit']) for _ in range(n_rows)],
    'requested_amount': np.random.choice([5000, 10000, 15000, 25000, 50000, 100000], size=n_rows),
    'term_months': np.random.choice([12, 24, 36, 48, 60], size=n_rows),
    'credit_score': np.random.randint(300, 850, size=n_rows),
    'risk_level': [np.random.choice(['low', 'medium', 'high']) for _ in range(n_rows)],
    'decision_status': [np.random.choice(['approved', 'declined', 'manual_review']) for _ in range(n_rows)],
    'approved_amount': np.random.choice([0, 5000, 10000, 15000, 25000, 50000], size=n_rows),
    'channel': [np.random.choice(['mobile', 'web', 'branch', 'partner']) for _ in range(n_rows)],
    'employee_review_flag': np.random.choice([True, False], size=n_rows, p=[0.2, 0.8]),
    'processing_time_sec': np.random.randint(5, 120, size=n_rows)
}

df = pd.DataFrame(data)
df.to_csv('applications.csv', index=False)
```

2. **Задание PySpark (process_applications.py):**
```
прикреплен на гите
```

3. **DAG-файл Airflow (`dataproc_automation.py`):**
```
прикреплен на гите
```

---

### Задание 3. Работа с топиками Apache Kafka с помощью PySpark

Реализовано считывание потоковых структурированных данных из Kafka, их десериализация, приведение к плоскому виду и потоковая запись на S3.

1. **Задание потоковой обработки PySpark Streaming (`kafka_to_s3.py`):**
```
прикреплен на гите
```

---

### Задание 4. Визуализация в DataLens

1. **Yandex Query:** Создано подключение (Connection) к бакету Object Storage и привязка к данным `parquet_my` с маской пути `processed/kafka_flat_parquet/*.parquet` для автоматического сбора всех кусочных Parquet-файлов.
2. **DataLens:** 
   * Не был настроен корректно