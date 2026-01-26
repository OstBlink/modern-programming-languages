# Kafka Producer

## Вторая часть работы

Вторая часть Consumer: https://github.com/LionVas/MPL

## Установка
1) Установить зависимости:
	```bash
	pip install -r requirements.txt
	```
2) Заменить ip в main.py:
	KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "<IP\>")  
	KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "<name\>")

## Запуск:
python -m uvicorn main:app --reload --port 8000

Открыть GUI: http://127.0.0.1:8000/
## Использование

### Тестовые файлы

Тестовые файлы лежат в папке `test_file/`
### Структуры запросов

**1) Ручной ввод — POST `/ingest/multi` (JSON)**

```json
{
  "tables": [
    {
      "table": "users",
      "columns": ["id", "name", "email"],
      "rows": [
        {"id": 1, "name": "Ann", "email": "ann@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"}
      ]
    }
  ],
  "source": "manual",
  "chunk_rows": 1000,
  "include_schema": true
}
```

**2) CSV upload — POST `/ingest/csv` (multipart/form-data)**  
Поля формы:

- `table` (string)
- `file` (.csv)
- `delimiter` (optional)
- `chunk_rows` (int)
- `include_schema` ("true"|"false")

**3) JSON upload — POST `/ingest/json` (multipart/form-data)**  
Поля формы:

- `file` (.json)
- `table` (optional; требуется если JSON = list[object])
- `chunk_rows` (int)
- `include_schema` ("true"|"false")

Поддерживаемые форматы JSON файла:

1. `list[object]` (тогда `table` передаётся в форме)
2. `{ "table": "...", "columns": [...], "rows": [...] }`
3. `{ "tables": [ {table, columns, rows}, ... ] }`

