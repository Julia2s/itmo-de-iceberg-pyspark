# DevOps Lakehouse: PySpark + Apache Iceberg

Вариант: **DevOps-инженер**, фильтр `trim(role)`. PySpark рассчитывает частоты и точные медианы зарплат для стеков из 1–3 навыков. Данные хранятся в Iceberg: Bronze → Silver с месячными партициями → Gold с версиями `hw3` (порог 30) и текущей (порог 10).

## Запуск

Окружение: Docker Desktop, Linux containers. Вход: `data/it_vacancies_2024.csv` ([SHA-256](reference/input-manifest.json)). Для повторного расчёта выбрать новый `run-id`; ниже используется `run-002`.

```powershell
docker compose build lakehouse
docker compose run --rm --entrypoint python lakehouse -m unittest discover -s tests -v

docker compose run --rm lakehouse run --run-id run-002 --backend local --as-of 2026-12-08
docker compose run --rm lakehouse verify --run-id run-002 --backend local

docker compose --profile s3 up -d --wait rustfs
docker compose run --rm lakehouse run --run-id run-002 --backend s3 --as-of 2026-12-08
docker compose run --rm lakehouse verify --run-id run-002 --backend s3

docker compose run --rm --entrypoint python lakehouse scripts/finalize.py --run-id run-002
docker compose run --rm -v iceberg-restore-run-002:/workspace/data/run-002/local --entrypoint python lakehouse scripts/restore_check.py --run-id run-002
docker compose --profile s3 stop rustfs
```

## Результаты

Сохранённый запуск: **run-20261208-01**. [Сводный отчёт и проверки](report/README.md).

| Режим | Отчёт | Данные проверки |
|---|---|---|
| Локальный | [Слои, качество, топ-10](report/run-20261208-01/local/report.md) | [Снапшоты](report/run-20261208-01/local/snapshots.json) |
| RustFS/S3 | [Слои, качество, топ-10](report/run-20261208-01/s3/report.md) | [Объекты S3](report/run-20261208-01/s3/s3-objects.json) |

[Тесты](report/tests.log), [восстановление архива](report/run-20261208-01/local/restore-verification.json), [сравнение локальной и S3-витрин](report/run-20261208-01/s3/backend-comparison.json).

Архив: `artifacts/run-20261208-01-local-iceberg.tar.gz`, 203 МБ ([манифест](artifacts/manifest.json)). Содержит SQLite-каталог и таблицы с историей снапшотов. При восстановлении используются исходные контейнерные пути `/workspace/data/run-20261208-01/local`.

## Правила расчёта

Навыки нормализуются через strip/lower/NFC и удаление повторов внутри вакансии. Зарплата — среднее границ вилки или единственная положительная граница, пересчитанная в net по коэффициентам ДЗ3.
Частоты включают вакансии без зарплаты; порог медианы применяется к числу пригодных зарплат.

Эталоны ДЗ3: [частоты](reference/hw3/results_v2/), [зарплаты и параметры](reference/hw3/results_salary/), [исходные функции](reference/hw3/source/common.py).
