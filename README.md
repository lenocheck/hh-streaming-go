# Дз-7: Потоковая обработка больших данных. Вариант 7: «Программист, разработчик на Go»

Потоковый конвейер: вакансии Go-разработчиков из слоя silver дз-6 по одной отправляются в Kafka, сервис с decision-моделью T-Decision-1 2B (Ollama) определяет грейд и формат работы, ответы дописываются в таблицу Apache Iceberg gold.vacancy_answers в каталоге дз-6.

Подробности выполнения, скриншоты и анализ: отчёт в папке report/, файл с ответами модели - results/vacancy_answers.csv

## Результаты

| Показатель | Значение |
|------------|----------|
| Вакансий отправлено / строк в Iceberg | 150 / 150, потерь и дублей нет |
| Модель | T-Decision-1 2B (Q4_K_M), Ollama 0.40.21, процессор; 2,8 ГБ на диске, 4,2 ГБ в памяти |
| Проверка на 20 самых длинных вакансиях | формат изменился при нарезке в 0 из 20; время выросло в 1,21 раза (куски 2000 симв.) и в 1,52 раза (1000); решение: не резать |
| Скорость | 13,4 вак./мин (9,9 с учётом простоя при остановке) |
| Лаг группы decision-service | 147 после отправки, 75 при остановке, 0 в конце; сквозной лаг стал 0 через 940 с |
| Тест остановки | kill -9 после 75 вакансий, пауза 3 мин 55 с, продолжение с offset 75, повторно обработано 0 |

## Архитектура

    batch.jsonl -> producer -> Kafka (vacancies) -> decision_service -> Kafka (answers) -> sink -> Iceberg (gold.vacancy_answers)
                                                         |
                                                 Ollama (T-Decision-1 2B)

Kafka (apache/kafka:3.9.0, KRaft, один брокер, два топика по одному разделу) и три сервиса работают в Docker, Ollama с моделью на Windows. Группы потребителей: decision-service и iceberg-sink.

## Структура репозитория

    hh-streaming-go/
        Dockerfile, .dockerignore, .gitignore, compose.yaml, requirements.txt, README.md
        schemas/    схемы сообщений (JSON Schema)
        scripts/    create_topics.ps1, Modelfile.tdecision-16k
        src/        код программ
        data/       batch.jsonl (150 вакансий), longest20.jsonl (20 самых длинных)
        logs/       журналы сервисов и транскрипты PowerShell
        outputs/    вывод проверок
        results/    vacancy_answers.csv (ответы из таблицы Iceberg), метрики, проверки модели
        report/     отчёт (pdf)

## Программы (src/)

| Файл | Назначение                                                          |
|------|---------------------------------------------------------------------|
| common.py, decide.py | общие настройки; клиент модели, нарезка текста, объединение ответов |
| spark_common.py | подключение к каталогу Iceberg (из дз-6)                            |
| 10_prepare_batch.py | отбор 150 вакансий из silver (описание берётся из bronze)           |
| producer.py | отправитель: батч -> топик vacancies                                |
| decision_service.py | сервис модели: vacancies -> Ollama -> answers                       |
| sink.py | приёмник: answers -> таблица Iceberg                                |
| monitor.py, 50_metrics.py, 51_speed_series.py | замер лага и скорости                                               |
| 30_model_check.py, 31_debug_vacancy.py | проверка модели на 20 длинных вакансиях, разбор вакансий            |
| 40_check_table.py, 41_check_topics.py | проверка таблицы и топиков на потери и дубли, выгрузка csv          |
| 60_quality_check.py | сверка ответов с названиями вакансий и простым правилом по словам   |

## Что нужно для запуска

- Docker Desktop (WSL2) и Ollama (проверено на 0.40.21) на хосте.
- Образ hh-spark:1.0 и каталог hw6\warehouse с таблицами дз-6 (bronze.vacancies_raw, silver.go_vacancies): Dockerfile строится на образе hh-spark:1.0, compose монтирует ..\hw6\warehouse в /work/warehouse (метаданные Iceberg хранят такие пути). Как их получить: репозиторий дз-6, https://github.com/lenocheck/hh-iceberg-go.

## Воспроизведение (Windows PowerShell, из корня проекта)

    docker compose build stream
    docker compose up -d kafka stream
    .\scripts\create_topics.ps1
    docker compose exec -T stream python src/10_prepare_batch.py
    ollama pull hf.co/zaharinea/T-Decision-1-2B-SystemOne-GGUF:Q4_K_M
    ollama create tdecision-2b-16k -f scripts\Modelfile.tdecision-16k

Дальше в четырёх окнах PowerShell:

    docker compose exec stream python -u src/sink.py --flush-sec 30
    docker compose exec stream python -u src/decision_service.py
    docker compose exec stream python -u src/monitor.py
    docker compose exec stream python -u src/producer.py

Тест остановки: когда в журнале 75 обработанных вакансий, выполнить

    docker exec hh-stream pkill -9 -f decision_service.py

подождать 2-4 минуты и снова запустить decision_service.py. Проверка после завершения:

    docker compose exec -T stream python src/40_check_table.py --export results/vacancy_answers.csv
    docker compose exec -T stream python src/41_check_topics.py
    docker compose exec -T stream python src/50_metrics.py
    docker compose exec -T stream python src/60_quality_check.py

## Примечания

- Время в журналах и сообщениях указано в UTC (PowerShell показывает местное время, UTC+3).
- Файлы model_check_*_FG.csv и stage4_check_FG_*.txt относятся к порядку вопросов «формат, грейд», файлы *_GF - к итоговому порядку «грейд, формат».
- Ключей и паролей в репозитории нет.