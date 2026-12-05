# Фаза 6: поиск входов и выходов — как воспроизвести

Правила записаны до запуска: `phase6/PROTOCOL.md`.

## 1. Выгрузка путей цены на сервере

Только чтение базы, по одним суткам:

```
docker compose run --rm --no-deps -T bot marketpaths --day 2026-12-06
```

На тестовой ветке сервера — та же команда через образ `tgbot-marketcoins-test`. Из сообщения «🧭 Пути цены …» в теме
«Система» нужны все файлы: `coins_*`, `paths_*_NNN`, `wallets_*`, `stream_*`, `audit_*`. Их нужно сложить в одну
папку на сутки.

## 2. Эксперименты

Нужны Python 3.11+, numpy, pandas, а для тестов — pytest. Также нужен код репозитория: формула итога берётся из
`scanner/analytics`.

```
python phase6/run.py OUT_DIR DAY_DIR [DAY_DIR ...]            # поиск, отбор, проверка
python phase6/run.py OUT_DIR DAY_DIR [DAY_DIR ...] --final    # финальный тест для кандидатов
python -m pytest tests/test_phase6.py
```

Что получается в `OUT_DIR`:
- `results.csv` — все комбинации по частям данных (отладка, поиск, проверка, финальный тест);
- `report.txt` — сводка: отбор, проверка, задержки, события и выжившие.
