"""Тестовая выгрузка вакансий из Arbeitnow (ключ не нужен)."""
import json
import time
import urllib.request

URL = "https://www.arbeitnow.com/api/job-board-api?page={}"
PAGES = 3
OUT = "arbeitnow_sample.json"


def fetch(page):
    req = urllib.request.Request(
        URL.format(page), headers={"User-Agent": "jobmarket-dbt (personal research)"}
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def main():
    jobs = []
    for page in range(1, PAGES + 1):
        data = fetch(page).get("data", [])
        print(f"страница {page}: {len(data)} вакансий")
        if not data:
            break
        jobs.extend(data)
        time.sleep(3)

    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(jobs, f, ensure_ascii=False, indent=2)
    print(f"Всего {len(jobs)}, сохранено в {OUT}")


if __name__ == "__main__":
    main()
