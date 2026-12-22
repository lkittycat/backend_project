# Сценарий скринкаста

Запись экрана на 1–2 минуты подготовьте после запуска сервисов по README.
Скринкаст не входит в репозиторий: его необходимо записать в работающем
графическом окружении.

Перед записью выполните `python scripts/seed.py`, проверьте, что API, relay и
воркер работают, а Kafka-топики созданы. Команды ниже запускаются в каталоге
проекта после активации `.venv`; для JSON-ответов используется Python.

1. **0:00–0:20.** Откройте `http://localhost:8000/docs`, покажите `/predict` и
   `/async_predict`. Создайте задачу и сохраните её идентификатор:

   ```sh
   ITEM_ID=$(python -c 'import json; print(json.load(open("load/items.json"))[0])')
   curl -s -X POST http://localhost:8000/async_predict -H 'Content-Type: application/json' -H 'X-Request-ID: demo-trace' -d "{\"item_id\":$ITEM_ID}"
   ```

2. **0:20–0:45.** Покажите событие в брокере и записи relay и воркера:

   ```sh
   docker compose exec -T redpanda rpk topic consume moderation.requests -n 1 --offset start
   grep demo-trace logs/api.jsonl logs/relay.jsonl logs/worker.jsonl
   ```

   Логи в файлах появятся, если процессы запущены с `LOG_FILE`, как описано в
   разделе README про trace. Выполните `GET /moderation_result/{task_id}` с
   идентификатором из ответа и покажите статус `completed`.

3. **0:45–1:05.** Дважды вызовите `/simple_predict` для `ITEM_ID`; покажите
   счётчик `cache_requests_total` на `http://localhost:8000/metrics` до и после
   повторного запроса. Для сохранения корректности каждый запрос также сверяет
   данные объявления с PostgreSQL.

   ```sh
   curl -s -X POST http://localhost:8000/simple_predict -H 'Content-Type: application/json' -d "{\"item_id\":$ITEM_ID}"
   curl -s http://localhost:8000/metrics | grep '^cache_requests_total'
   ```

4. **1:05–1:30.** Откройте Prometheus на `http://localhost:9090` и Grafana на
   `http://localhost:3000`; покажите дашборд модерации, HTTP-метрики, кэш и
   обработку сообщений. При необходимости подождите интервал сбора метрик.
