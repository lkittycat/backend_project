# Модерация объявлений

[Скринкаст: демонстрация работы сервиса](https://disk.360.yandex.ru/i/XxjuKHH21dsfZg)

FastAPI + PostgreSQL 16. Нужен Python 3.11+, Docker с Compose и доступ к сети для установки зависимостей.

На Debian/Ubuntu для установки зависимости `psycopg2`, которую требует
мигратор, необходимы системные пакеты `libpq-dev` и `python3-dev` (для
выбранной версии Python); в системе также должен быть компилятор C.

## Запуск

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev --host 0.0.0.0
```

Документация API: http://127.0.0.1:8000/docs.

В проект перенесены реализация и материалы предыдущих домашних работ. Данные в
`load/results` и `observability/evidence`, а также снимки экрана — сохранённые
результаты предыдущих запусков, а не измерения текущего окружения. Исключение —
`observability/evidence/trace.json`: он обновлён сквозной проверкой 22.12.2026.

## Периодическое обслуживание

Примеры расписаний находятся в `jobs/crontab.example`: мониторинг запускается
каждые пять минут, очистка — ежедневно. Перед установкой в crontab замените
пути на абсолютные и задайте `DATABASE_URL`, если отличается от стандартного.
Ручной запуск: `python -m jobs.moderation_monitor` и `python -m jobs.cleanup`.
Очистка удаляет только отправленные записи outbox и записи processed_events
старше 30 дней; срок задаётся `CLEANUP_RETENTION_DAYS`. PostgreSQL advisory lock
предотвращает параллельный запуск на разных машинах. Срок хранения записей
идемпотентности должен превышать максимальный срок повторной доставки или
ручного переигрывания сообщений Kafka; более старые сообщения не защищены от
повторной обработки этим механизмом.

База по умолчанию: `postgresql://postgres:postgres@localhost:5435/hw`.
Другое подключение задаётся через `DATABASE_URL`, для мигратора — через `-c`.
Настройки мигратора лежат в `db/migrations.yml`.

Если при установке на Mac возникает `library 'ssl' not found`:

```sh
ARCHFLAGS="-arch $(uname -m)" LDFLAGS="-L$(brew --prefix openssl@3)/lib" \
  pip install -r requirements-dev.txt
```

## Ручки

- `GET /` — проверка работы сервиса.
- `POST /predict` — предсказание по данным объявления и продавца.
- `POST /simple_predict` — предсказание по `item_id`.

```sh
curl -X POST http://127.0.0.1:8000/simple_predict \
  -H 'Content-Type: application/json' \
  -d '{"item_id": 1}'
```

Ответ: `true`, если продавец не подтверждён и у объявления нет фотографий,
иначе `false`. Некорректный запрос возвращает 400, отсутствующее объявление —
404, внутренняя ошибка — 500.

Основные таблицы объявлений и продавцов: `users` и `items`. Поле `items.seller_id` ссылается на
`users.id`. Записи создаются через `UserRepository.create` и
`ItemRepository.create`. Для `/simple_predict` данные получаются одним `JOIN`.

## Тесты

```sh
python -m pytest -q
```

С проверкой PostgreSQL:

```sh
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw python -m pytest -q
```

Без `TEST_DATABASE_URL` тесты с БД пропускаются. Тестовые данные создаются
фикстурами и откатываются после каждого теста.

## Асинхронная модерация

После запуска зависимостей и миграций создайте топики и запустите процессы
в отдельных терминалах из каталога проекта:

```sh
./docker/redpanda/create_topics.sh
fastapi dev --host 0.0.0.0
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Адрес Kafka по умолчанию — `localhost:9092`; его можно изменить через
`KAFKA_BOOTSTRAP_SERVERS`. Консоль Redpanda: http://localhost:8080.
`POST /async_predict` принимает `{"item_id": 1}` и возвращает идентификатор
задачи; её статус и результат доступны через `GET /moderation_result/{task_id}`.
Relay может отправить событие повторно после сбоя, поэтому воркер сохраняет
идентификатор обработанного события вместе с результатом в транзакции.

Для мониторинга создайте каталог `logs`, исправьте абсолютные пути в
`jobs/crontab.example` и добавьте строку в crontab. Скрипт каждые пять минут
дописывает метрики в `logs/moderation_monitor.log`.

Аудит-запись в `logs/predictions.jsonl` может потеряться при перезапуске сразу
после ответа: BackgroundTasks выполняется в процессе приложения и не сохраняется
в очереди. Для задач модерации используется транзакционный outbox, чтобы задача
не терялась при остановке приложения или недоступности Kafka.

## Redis и закрытие объявлений

Redis запускается вместе с остальными сервисами. При запуске Python-процессов
на хосте используется `redis://localhost:6379/0`; адрес можно задать через
`REDIS_URL`. После обновления выполните `pgmigrate -d db -t latest migrate`.
`GET /moderation_result/{task_id}` сохраняет завершённый результат в Redis на
час; ожидающие и неуспешные задачи читаются из PostgreSQL. Если Redis недоступен,
чтение и запись кэша логируют ошибку и продолжают работу через PostgreSQL.
Таймаут подключения и операции Redis — 150 мс. Перезапуск API после
восстановления Redis не нужен. Перед выдачей кэшированного результата задачи
проверяется её существование в БД: неудачная инвалидация при закрытии объявления
не приводит к выдаче удалённой задачи после восстановления Redis.

`POST /close` с телом `{"item_id": 1}` закрывает объявление и удаляет все его
сохранённые результаты, включая записи в кэше. Закрытое объявление нельзя снова
передать на модерацию. Обработка модели имитируется задержкой от 100 мс до 6 с;
для сохранённого результата повторное чтение выполняется из кэша.

Тесты разделены по маркеру:

```sh
python -m pytest -m 'not integration'
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw \
TEST_REDIS_URL=redis://localhost:6379/1 python -m pytest -m integration
```


## Наблюдаемость и устойчивость

```sh
docker compose up -d --wait
pgmigrate -d db -t latest migrate
./docker/redpanda/create_topics.sh
```

Три процесса запускаются на хосте, каждый в своём терминале с активной `.venv`:

```sh
fastapi dev --host 0.0.0.0
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Prometheus: http://localhost:9090/targets, три job `api`, `worker`, `relay`,
сбор каждые 5 с. Экспортеры: API `/metrics` на 8000, worker на 8001,
relay на 8002. Grafana: http://localhost:3000/d/moderation — datasource и
дашборд подключаются автоматически. Процессы работают в одном экземпляре;
для нескольких API worker-процессов нужна отдельная настройка multiprocess
registry Prometheus. Для воспроизводимых измерений используйте один процесс.

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `MODEL_DELAY_MIN_S` | `0.1` | Минимальная задержка модели |
| `MODEL_DELAY_MAX_S` | `6` | Максимальная задержка модели |
| `MODEL_FAILURE_RATE` | `0` | Вероятность исключения `ModelError` |
| `MODEL_TIMEOUT_S` | `3` | Таймаут каждого вызова модели |
| `MODEL_MAX_CONCURRENCY` | `32` | Общий лимит модели для обеих синхронных ручек; `0` отключает ограничение |
| `MODEL_QUEUE_TIMEOUT_S` | `0.01` | Максимальное ожидание места в bulkhead |
| `DB_ACQUIRE_TIMEOUT_S` | `0.2` | Ожидание соединения из пула |
| `PREDICTION_CACHE_ENABLED` | `true` | Кэш `/simple_predict`; `false` для проверки fault injection |

Границы задержки и доля ошибок сохранены из предыдущего ДЗ; новый таймаут
намеренно меняет поведение медленных вызовов: `/predict` и `/simple_predict`
отвечают 503 с предложением `/async_predict`. Воркер считает таймаут и
`ModelError` временной ошибкой: до трёх попыток с backoff и jitter, затем DLQ.
Искусственная задержка асинхронная и отменяется по таймауту.

Соединение с PostgreSQL занято только на запросы и транзакции; модель работает
после освобождения соединения, в том числе в воркере. По закону Литтла
число занятых соединений равно интенсивности запросов, умноженной на время
удержания: ожидание модели быстро исчерпало бы даже пул из 10 соединений.
Ожидание пула ограничено 200 мс, ошибка подключения или исчерпание дают 503.

`/simple_predict` сначала запрашивает кэш по идентификатору, затем проверяет
открытое объявление одним JOIN и сравнивает отпечаток данных с сохранённым в
кэше. TTL — час. Так не возвращается устаревший результат при изменении или
закрытии объявления, даже если Redis был недоступен при инвалидации. Модель
при попадании в кэш не вызывается, но тёплый сценарий по-прежнему зависит от
PostgreSQL и не устраняет запрос к нему. Идентификаторы есть только в ключах
Redis и логах, в лейблах Prometheus их нет. Cache hit ratio относится к чтениям
`hit / (hit + miss)`; ошибки чтения/записи показаны отдельно.

- `GET /health/live`: всегда 200, без зависимостей.
- `GET /health/ready`: `SELECT 1` (общий таймаут 500 мс) и Redis PING (300 мс).
  PostgreSQL недоступен — 503; только Redis недоступен — 200 и
  `{"status":"degraded","dependencies":{"postgresql":"ok","redis":"unavailable"}}`.
- `/metrics` и обе health-ручки исключены из HTTP-метрик.

Проверка деградации Redis (для короткой модели, чтобы отдельно исключить таймаут):

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 fastapi dev --host 0.0.0.0
# В другом терминале, подставьте существующий item_id из load/items.json:
docker compose stop redis
curl -X POST http://localhost:8000/simple_predict -H 'Content-Type: application/json' -d '{"item_id":1}'
docker compose start redis
```

Ожидается 200 при остановленном Redis и восстановление hit ratio без перезапуска
API. Если item_id не существует или закрыт, ответ 404.

Цели, PromQL и расчёт error budget описаны в [SLO.md](SLO.md): доступность
99.5%, задержка 99% до 500 мс, окно 30 дней.
Для проверки burn rate используйте отдельный запуск API без кэша, иначе тёплый
кэш скрывает искусственные сбои модели:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_FAILURE_RATE=0.2 PREDICTION_CACHE_ENABLED=false fastapi dev --host 0.0.0.0
# В другом терминале:
docker compose run --rm k6 run -e RATE=20 -e DURATION=5m /scripts/k6.js
```

Предварительно выполните seed ниже. Ошибки thresholds в этом эксперименте
ожидаются. На http://localhost:9090/alerts алерт должен стать firing после
накопления точек и минуты `pending`. Существующая история успешных запросов
может задержать превышение порога на часовом окне.

Проверка 20.12.2026: при `MODEL_FAILURE_RATE=0.2` и отключённом кэше
k6 за 5 минут при 100 RPS выполнил 30 000 запросов, из них 5907 (19.69%)
завершились ошибкой. Пропущенных итераций нет, p99 — 307 мс.
`SimplePredictErrorBudgetBurn` перешёл в `firing`; состояние сохранено в
[`alert.json`](observability/evidence/alert.json), исходный результат —
[`fault-100.json`](load/results/fault-100.json). Порог 7.2% превышен
на обоих окнах. Повышение RATE с 20 до 100 понадобилось из-за истории
предыдущих успешных прогонов в часовом окне.

![Prometheus: SimplePredictErrorBudgetBurn firing](observability/screenshots/alert.png)

## Нагрузочное тестирование

Подготовьте 1000 открытых объявлений; реальные ID сохраняются в `load/items.json`
(не предполагается, что sequence начинается с 1). Каждый повторный seed создаёт
новый отдельный набор и заменяет файл ID.

```sh
python scripts/seed.py
```

Перезапустите API с короткой моделью и выделенной для эксперимента БД Redis 2:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 REDIS_URL=redis://localhost:6379/2 fastapi dev --host 0.0.0.0
```

Один прогон:

```sh
docker compose run --rm k6 run -e RATE=20 -e DURATION=2m /scripts/k6.js
```

Серия из трёх RATE, для каждого холодный и тёплый прогон:

```sh
python scripts/run_load.py --rates 20 100 300 --duration 2m
```

Скрипт очищает только выделенную Redis DB 2 перед холодным прогоном (`FLUSHDB`,
эквивалент пустого кэша без удаления других БД), затем сразу запускает тёплый.
API обязательно должен использовать DB 2. JSON k6, логи и дельты cache counters
сохраняются в `load/results/`; таблица строится из измерений командой:

```sh
python scripts/load_report.py load/results/cold-20.json load/results/warm-20.json
```

k6 использует `constant-arrival-rate`: RATE и DURATION задаются через `-e`.
Если появляются `dropped_iterations`, заданный RPS не достигнут; увеличьте VUS
и MAX_VUS, проверьте ресурсы генератора. Thresholds проверяют доступность,
задержку, 200-ответы и отсутствие пропущенных итераций.

Измерения выполнены 20.12.2026 на macOS, Python 3.13, один процесс uvicorn,
пул PostgreSQL до 10 соединений, зависимости и k6 в Docker Desktop на том же
ноутбуке. Задержка модели 50–300 мс, failure rate 0. Первые прогоны 20/100 RPS
выполнены с access-log; серия 300/500/750 — с `--no-access-log`:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 REDIS_URL=redis://localhost:6379/2 uvicorn main:app --host 0.0.0.0 --port 8000 --no-access-log
python scripts/run_load.py --rates 300 500 750 --duration 1m --max-vus 300
```

Фактическая длительность: 20/100/500/750 — по минуте на режим, 300 — по
30 секунд. В каждой паре длительность и набор ID одинаковы. p50/p95/p99 —
миллисекунды, ошибки включают сетевые ошибки и неуспешные HTTP-ответы.
Cache hit ratio рассчитан дельтой тех же counters, что показаны на дашборде,
за точный интервал прогона, без размытия соседними прогонами в 5-минутном окне.

| Run | RPS | p50 ms | p95 ms | p99 ms | Errors % | Cache hit % |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| cold-20 | 19.98 | 106.74 | 300.07 | 424.33 | 0.17 | 41.12 |
| warm-20 | 20.01 | 5.79 | 232.37 | 294.86 | 0.00 | 82.51 |
| cold-100 | 100.05 | 4.45 | 260.24 | 351.32 | 0.00 | 83.15 |
| warm-100 | 100.02 | 3.93 | 31.46 | 141.04 | 0.05 | 99.95 |
| cold-300 | 299.99 | 2.36 | 218.99 | 295.45 | 0.24 | 88.26 |
| warm-300 | 299.98 | 2.00 | 8.04 | 68.04 | 0.00 | 100.00 |
| cold-500 | 499.99 | 1.73 | 110.91 | 275.11 | 0.07 | 96.33 |
| warm-500 | 495.51 | 1.91 | 63.39 | 510.92 | 1.51 | 100.00 |
| cold-750 | 749.16 | 1.88 | 192.88 | 377.22 | 1.31 | 97.44 |
| warm-750 | 745.39 | 1.76 | 155.24 | 427.60 | 0.83 | 100.00 |

Холодный прогон начинается с пустого кэша, но прогревает его во время теста.
При 100 RPS прогрев снизил p99 с 351 до 141 мс, при 300 — с 295 до 68 мс.
Кэш почти полностью исключает модель, но каждый запрос всё равно проверяет
объявление в PostgreSQL, поэтому при 500/750 RPS тёплый кэш не гарантирует SLO.

**Подтверждённая рабочая точка — 300 RPS:** оба режима соблюли SLO и не имели
`dropped_iterations`. Первое нарушение в исследованной последовательности —
тёплый прогон 500 RPS: 1.51% ошибок и 1.04% ответов медленнее 500 мс.
Холодный 500 RPS прошёл обе цели; это показывает вариативность общего хоста,
поэтому точный универсальный предел нельзя приравнивать к одному результату.
На 750 RPS доступность нарушена в обоих режимах (1.31% / 0.83% ошибок).

В интервале 300–750 RPS на графиках: p99 ожидания соединения до 433 мс,
таймауты пула до 12.8/с и in-flight до 129. Скорость 5xx совпадает с таймаутами
получения соединения: непосредственная причина отказов — ожидание доступа к
PostgreSQL. Модель при этом имеет p99 около 300 мс, CPU API — максимум 0.67
ядра; данные не показывают устойчивого насыщения CPU. Пятиисекундный scrape
видит до 8 занятых соединений из 10 и может пропускать короткие пики; это не
доказательство максимальной производительности самой БД. Генератор и зависимости
делят ресурсы ноутбука, поэтому результат следует повторить на изолированном хосте.

На тёплом 500 RPS k6 пропустил 266 итераций, на 750 — 49 / 116 в cold / warm.
Таким образом, заданный темп немного не достигнут, и эти прогоны показывают
нарушение SLO в данном окружении, а не строгую оценку мощности одного API.
Дополнительный стресс 1000 RPS дал 550 / 679 фактических RPS, ошибки 81.6% /
52.1% и десятки тысяч dropped iterations; в этом режиме перегружен и генератор.
На нём видны до 3779 in-flight и до 291 таймаута пула в секунду.
Отдельный cold-200 пересёкся с запуском renderer и имеет dropped iterations;
он сохранён в исходных данных, но не используется для вывода о границе сервиса.

Исходные сводки k6: [`load/results`](load/results/). Исторические PromQL-ряды:
[`capacity.json`](observability/evidence/capacity.json) и
[`overload.json`](observability/evidence/overload.json). Снимок дашборда с
интервалами 300–750 RPS (время на оси UTC):

![Grafana: нагрузка, SLI, CPU и пул PostgreSQL](observability/screenshots/capacity.png)

Дашборд самого тяжёлого прогона (1000 RPS, абсолютный интервал из
`overload.json`; этот режим перегружает также генератор):

![Grafana: стресс при 1000 RPS](observability/screenshots/overload.png)

Проверка настоящего отказа Redis: `/simple_predict` — 200 за 252 мс,
readiness — 200/degraded. После `docker compose start redis` readiness стал
ok, запрос занял 5 мс без перезапуска API. Сырые ответы:
[`redis_degradation.json`](observability/evidence/redis_degradation.json).

Для воспроизведения PNG используется официальный
[Grafana image rendering API](https://grafana.com/docs/grafana/latest/setup-grafana/image-rendering/).
Renderer подключается отдельно и не нужен для обычной работы дашборда:

```sh
docker compose -f docker-compose.yml -f observability/compose.render.yml up -d grafana renderer
python scripts/render_dashboard.py --start now-15m --end now --output observability/screenshots/capacity.png
```

Рендерить графики лучше после завершения измерения с абсолютным `--start` и
`--end` (Unix milliseconds), чтобы Chromium не влиял на нагрузочный результат.
Для скриншота алерта во время fault injection: `python scripts/capture_alert.py --wait 120`.
Команда ожидает именно `firing`, сохраняет ответ Prometheus и страницу `/alerts`;
используется тот же дополнительный renderer со стандартным локальным токеном.

## Проверки текущего ДЗ

```sh
python -m pytest -m 'not integration' -q
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw TEST_REDIS_URL=redis://localhost:6379/1 python -m pytest -m integration -q
docker compose config --quiet
docker compose exec prometheus promtool check config /etc/prometheus/prometheus.yml
docker compose exec prometheus promtool check rules /etc/prometheus/alerts.yml
```

Новые unit-тесты проверяют метрики разницей до/после, шаблоны маршрутов и 404,
исключения и in-flight, таймауты обеих синхронных ручек, недоступный Redis,
матрицу health checks, исчерпание пула, ретраи/DLQ и timeout воркера.
Интеграционные тесты требуют поднятых PostgreSQL и Redis.

Проверено 20.12.2026: **95 unit-тестов и 22 интеграционных теста прошли**;
`docker compose config` и `promtool check config` (включая `alerts.yml`) успешны.
Все три targets (`api`, `worker`, `relay`) доступны Prometheus.

## Бонус 1: bulkhead и load shedding

`/predict` и `/simple_predict` используют один `asyncio.Semaphore` на процесс
API. Место занимается только при вызове модели: попадания в кэш не занимают
семафор. Ожидание ограничено `MODEL_QUEUE_TIMEOUT_S`, после него ответ —
`503 {"detail":"Model capacity exhausted; retry later"}` с `Retry-After: 1`.
Слот освобождается при успехе, исключении, таймауте и отмене запроса. Воркер
не использует лимит синхронных ручек. `model_in_flight` показывает текущие
вызовы, `model_rejected_total` — отказы на входе в модель; оба без лейблов.
Отказ bulkhead не считается ошибкой или таймаутом самой модели.
Эти метрики добавлены на дашборд Grafana.

Сравнение выполнено 20.12.2026: один процесс, `/simple_predict`, 750 RPS
(выше первого нарушения SLO на 500 RPS из основной части), по 30 секунд,
задержка модели 50–300 мс, ошибки модели выключены. Кэш отключён в обоих
прогонах, иначе после прогрева семафор почти не использовался бы. Прогоны
идут последовательно на отдельном API :8010; обычный API :8000 остаётся доступен.

```sh
python scripts/compare_bulkhead.py --rate 750 --duration 30s --capacity 32
```

| Режим | Фактический RPS | p99 успешных, мс | Ошибки | Пик вызовов модели | Dropped iterations |
| --- | ---: | ---: | ---: | ---: | ---: |
| Без ограничения (`0`) | 741.83 | 720.73 | 4.35% | 282 | 111 |
| Bulkhead (`32`), очередь 10 мс | 748.44 | 809.00 | 76.24% | 32 | 0 |

p99 взят из отдельного k6 Trend `successful_request_duration`, в который
попадают только HTTP 200. Доля ошибок — `http_req_failed` среди завершённых
запросов; прерванные в конце итерации отдельно остаются в отчёте k6.
Bulkhead действительно удержал число вызовов на 32 и отклонил 16 621 вызов.
С таким лимитом модель может обслужить около `32 / 0.175 = 183` RPS до учёта
накладных расходов; большая доля отказов при 750 RPS ожидаема.

В этом окружении p99 успешных запросов **не улучшился**: bulkhead защищает
число вызовов модели, но запросы продолжают обращаться к PostgreSQL до
семафора, а API, генератор и зависимости делят один ноутбук. Вывод об улучшении
общей задержки по этим результатам делать нельзя. Для защиты БД нужен
отдельный предел на входе или её пул; лимит модели этого не обеспечивает.
Без ограничения также были dropped iterations, поэтому 750 RPS полностью
достигнуты не были. Сравнение относится к этому эксперименту с выключенным кэшем.

После окончания нагрузки проведено пять серий по 20 запросов с интервалом
в секунду. Уже первая серия без ограничения завершилась за 0.424 с,
с bulkhead — за 0.360 с; в обеих все ответы 200 и p99 < 500 мс.
Во всех следующих сериях ошибок также не было, активные вызовы после серии — 0.
Таким образом, обе конфигурации восстановились к первому измерению после
нагрузки; более точное время восстановления этим методом не измеряется.
В каждой короткой серии эмпирический p99 консервативно оценён максимумом.
`gracefulStop=0s` убирает ожидание завершения клиентских итераций в конце
нагрузки; время восстановления отсчитывается от завершения процесса k6,
включая его накладные расходы на завершение.

Исходные отчёты: [без ограничения](load/results/bulkhead-unlimited.json),
[с ограничением](load/results/bulkhead-limited.json),
[метрики и все серии восстановления](observability/evidence/bulkhead.json).

## Бонус 2: сквозной trace_id

Middleware принимает `X-Request-ID` (1–128 букв ASCII, цифр или `._:-`)
или создаёт UUID; неподходящий заголовок заменяется UUID. Значение хранится
в `contextvars.ContextVar`, возвращается в `X-Request-ID` даже при ошибках
и сбрасывается по окончании запроса. Параллельные запросы имеют отдельный контекст.

Миграция V004 добавляет `outbox.trace_id`. API сохраняет его в этой колонке
и payload, relay передаёт Kafka header `trace_id`, воркер устанавливает свой
контекст на время обработки, включая ретраи и DLQ. Для старых сообщений без
заголовка воркер берёт значение из payload или генерирует новое. После каждого
сообщения контекст сбрасывается. В лейблы метрик идентификатор не добавляется.

Все процессы используют JSON-логи: `timestamp`, `level`, `logger`, `message`,
`trace_id`; ошибки сериализуются в одну JSON-строку. Для служебных сообщений
вне запроса/события `trace_id` равен `-`. `LOG_FILE` включает запись в файл
в дополнение к stderr. Запуск из трёх терминалов:

```sh
pgmigrate -d db -t latest migrate
LOG_FILE=logs/api.jsonl fastapi dev --host 0.0.0.0
LOG_FILE=logs/relay.jsonl python -m jobs.outbox_relay
LOG_FILE=logs/worker.jsonl python -m jobs.moderation_worker
```

Результат последней сквозной проверки и связанные логи сохранены в
[trace.json](observability/evidence/trace.json). Ниже — пример из предыдущего
набора данных, где использовался `item_id=45`:

```sh
curl -i -X POST http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: bonus-a0753c8e7f3945e794a295d4d905fbc8' \
  -d '{"item_id":45}'
# HTTP 200, X-Request-ID: bonus-a0753c8e7f3945e794a295d4d905fbc8
# {"task_id":39,"status":"pending"}
grep 'bonus-a0753c8e7f3945e794a295d4d905fbc8' logs/api.jsonl logs/relay.jsonl logs/worker.jsonl
```

Ниже по одной реальной строке из каждого файла:

```json
{"timestamp":"2026-12-20T20:00:43.236935+00:00","level":"INFO","logger":"repositories.tasks","trace_id":"bonus-a0753c8e7f3945e794a295d4d905fbc8","message":"Moderation task added to outbox","task_id":39,"event_id":"850c384d-9d0f-4de2-b944-b686ede316fa"}
{"timestamp":"2026-12-20T20:00:43.433106+00:00","level":"INFO","logger":"__main__","trace_id":"bonus-a0753c8e7f3945e794a295d4d905fbc8","message":"Outbox event published to Kafka","event_id":"850c384d-9d0f-4de2-b944-b686ede316fa"}
{"timestamp":"2026-12-20T20:00:43.692851+00:00","level":"INFO","logger":"__main__","trace_id":"bonus-a0753c8e7f3945e794a295d4d905fbc8","message":"Moderation result saved","task_id":39,"event_id":"850c384d-9d0f-4de2-b944-b686ede316fa"}
```

Задача 39 завершилась: `{"task_id":39,"status":"completed","is_violation":false,"error_message":null}`.
Для нового примера после seed: `python scripts/capture_trace.py`.

Проверки бонусов входят в `tests/test_bonus.py`: конкурентные вызовы и отказ
обеих ручек, освобождение слотов при исключении и отмене, заголовок ответа,
изоляция контекста, JSON-формат, перенос контекста в DLQ и интеграционная
проверка API → outbox → relay → worker. После добавления бонусов полный набор:
**126 тестов прошли**, включая PostgreSQL и Redis.
