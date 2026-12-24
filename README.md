# jobmarket-dbt

Анализ европейского рынка вакансий в данных: какие роли и инструменты нужны.

Стек: Python, Airflow, PostgreSQL, dbt, Docker Compose.

Статус: этап 1, сбор данных. Описание проекта: [docs/spec.md](docs/spec.md).

## Тестовая выгрузка
    python3 scripts/arbeitnow_sample.py

## Запуск
    cp .env.example .env   # если .env ещё нет
    docker compose up -d
Airflow: http://localhost:8080, пароль admin:
    docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
Postgres: localhost:5433, база jobs.
