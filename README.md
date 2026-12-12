# Сервис модерации объявлений

## Запуск

Из корня проекта в виртуальном окружении Python 3.11+:

```bash
pip install -r requirements.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Если `psycopg2` собирается из исходников как зависимость `yandex-pgmigrate`, понадобятся C-компилятор, заголовки Python и `pg_config`. В Debian и Ubuntu их предоставляют пакеты `build-essential`, `python3-dev` и `libpq-dev`.

В отдельных терминалах с активированным виртуальным окружением запустите три процесса:

```bash
uvicorn main:app --port 8000
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

По умолчанию PostgreSQL доступна на `localhost:5435` (база `hw`), Kafka — на `localhost:9092`. Их адреса можно переопределить переменными `DATABASE_URL` и `KAFKA_BOOTSTRAP_SERVERS`. Настройки мигратора хранятся в `db/migrations.yml`.

[Документация API](http://127.0.0.1:8000/docs) · [Redpanda Console](http://localhost:8080/groups)

## API

- `POST /predict` принимает параметры объявления в JSON.
- `POST /simple_predict?item_id=1` читает данные объявления и продавца одним запросом.
- `POST /async_predict` принимает `{"item_id":1}` и возвращает `202` с `{"task_id":1,"status":"pending"}`. Задача и событие сохраняются в одной транзакции PostgreSQL. Relay опубликует событие, когда Kafka будет доступна.
- `GET /moderation_result/1` возвращает `task_id`, `status` (`pending`, `completed` или `failed`), `is_violation` и `error_message`.

У синхронных ручек `true` означает, что объявление прошло модерацию. У асинхронного результата `is_violation: true` означает, что найдено нарушение. Подтверждённый продавец проходит модерацию всегда. Для неподтверждённого продавца требуется хотя бы одно изображение.

Некорректные данные дают `400`. Отсутствующее объявление при постановке задачи или вызове `/simple_predict`, как и отсутствующая задача при проверке статуса, дают `404`.

## Доставка и три воркера

Relay блокирует строки через `FOR UPDATE SKIP LOCKED` и отмечает их после подтверждения Kafka. Сбой между публикацией и коммитом PostgreSQL может привести к повторной доставке. Воркер резервирует `event_id` и сохраняет результат в одной транзакции. Временные сбои дают до трёх попыток с backoff и jitter. При окончательной ошибке воркер публикует исходное сообщение и сведения об ошибке в `moderation.requests.dlq` и сохраняет статус `failed`, если задача известна. Offset подтверждается после сохранения результата или после успешной отправки в DLQ и записи ошибки.

Для распределения трёх партиций запустите три экземпляра воркера в группе `moderation-worker`. В каждом терминале задайте свой `KAFKA_CLIENT_ID` с номером от 1 до 3:

```bash
KAFKA_CLIENT_ID=moderation-worker-1 python -m jobs.moderation_worker
```

На скриншоте Redpanda Console в разделе **Consumer Groups** партиции `0`, `1` и `2` закреплены за тремя разными воркерами.

![Распределение трёх партиций moderation.requests по трём воркерам группы moderation-worker](docs/redpanda-consumer-groups.png)

**Порядок одного объявления сохраняется.** Создание задач для одного объявления сериализовано блокировкой строки объявления. Relay публикует сначала самое раннее неотправленное событие для каждого ключа. Kafka назначает все сообщения с одинаковым `item_id` одной партиции, а её текущий владелец обрабатывает сообщения последовательно. Это справедливо при фиксированном числе партиций. При повторной доставке уже обработанное событие пропускается.

При `SIGTERM` или `SIGINT` воркер завершает текущее сообщение, подтверждает его offset, закрывает consumer и producer и выходит с кодом `0`. Если инфраструктура недоступна, неподтверждённое сообщение остаётся доступным для повторной доставки.

## Аудит и cron

Синхронные ручки пишут результат в `logs/predictions.jsonl` через FastAPI `BackgroundTasks`. При немедленном перезапуске запись может потеряться, поскольку задача выполняется в процессе API после отправки ответа. Задачи модерации сохраняются в PostgreSQL вместе с outbox, поэтому переживают перезапуск.

`jobs/moderation_monitor.py` раз в пять минут пишет метрики очереди в `logs/moderation_monitor.log`. Флаг `alert` включается, когда самой старой задаче в `pending` больше 10 минут. При недоступной БД записывается строка с `ok: false`. Локальный `flock` предотвращает наложение запусков.

`jobs/outbox_cleanup.py` ежедневно удаляет опубликованные события старше суток и отметки обработанных событий старше семи дней. При занятом `pg_try_advisory_lock` процесс сразу выходит.

Для cron используйте `jobs/crontab.example`. Замените `/opt/backend` абсолютным путём к проекту и заранее создайте каталог `logs`.

## Тесты

Интеграционным тестам нужна отдельная PostgreSQL с применёнными миграциями. Kafka в наборе тестов заменена моками.

```bash
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U postgres hw_test
pgmigrate -d db -c 'dbname=hw_test user=postgres host=localhost port=5435 password=postgres' -t latest migrate
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5435/hw_test pytest
```
