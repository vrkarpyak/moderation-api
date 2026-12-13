# Фоновая модерация объявлений

`POST /async_predict` принимает JSON с целым положительным `item_id`, создаёт задачу и событие в outbox в одной транзакции и отвечает HTTP 202. Клиент получает `task_id` и опрашивает `GET /moderation_result/{task_id}`. Статус задачи — `pending`, `completed` или `failed`. Некорректный ID даёт HTTP 400, отсутствующее объявление или задача — HTTP 404.

`POST /predict` и `GET /simple_predict?item_id=123` продолжают возвращать JSON `true` или `false`. Нарушение есть у неверифицированного продавца, который разместил объявление без изображений. Воркер применяет то же правило.

## Установка и запуск

Из каталога `hw4` с Python 3.12 и Docker Compose:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps yandex-pgmigrate==1.0.13
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

`--no-deps` позволяет мигратору использовать `psycopg2-binary` и остальные зависимости, уже установленные из `requirements.txt`.

В трёх отдельных терминалах из каталога `hw4` с активированным виртуальным окружением запустите по одной команде.

```bash
fastapi dev main.py
```

```bash
python -m jobs.outbox_relay
```

```bash
python -m jobs.moderation_worker
```

Compose запускает PostgreSQL на порту 5435, Redpanda на порту 9092 и консоль Redpanda на порту 8080. При необходимости измените адрес БД через `DATABASE_URL` и передайте его мигратору как `pgmigrate -c "$DATABASE_URL" -d db -t latest migrate`. Брокеры можно задать через `KAFKA_BOOTSTRAP_SERVERS`.

## Проверка запроса

Для проверки на пустой базе создайте объявление без фотографий у неверифицированного продавца.

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'sql'
with seller as (
    insert into users (first_name, last_name, is_verified, violations_qty)
    values ('иван', 'петров', false, 0)
    returning id
)
insert into items (seller_id, name, description, category, images_qty)
select
    id
    , 'велосипед'
    , 'продаю велосипед'
    , 2
    , 0
from seller
returning id
;
sql
```

В первую команду подставьте ID объявления, во вторую — `task_id` из ответа.

```bash
curl -sS -X POST http://127.0.0.1:8000/async_predict \
  -H 'content-type: application/json' -d '{"item_id":1}'
curl -sS http://127.0.0.1:8000/moderation_result/1
```

После обработки задачи статус будет `completed`, а `is_violation` — `true`.

## Доставка и ошибки

Relay блокирует только выбранные строки `outbox` с `for update skip locked` и ставит `published_at` после подтверждения Kafka. Если процесс остановится между публикацией и коммитом PostgreSQL, он сможет отправить то же событие повторно.

Воркер сохраняет результат и `event_id` в одной транзакции. При повторном событии он пропускает предсказание. Временная ошибка даёт до трёх попыток, с растущей паузой и случайной добавкой. Постоянная ошибка или исчерпание попыток отправляет событие в DLQ. Offset подтверждается после сохранения результата или после публикации в DLQ и записи ошибки. Если процесс остановится после подтверждения DLQ брокером, но до коммита БД, DLQ тоже может получить повтор.

Задача хранит исходный `item_id` после удаления объявления. Если воркер больше не находит объявление, задача становится `failed` с причиной `item not found`. Сообщение, из которого невозможно прочитать идентификаторы события и задачи, попадает в DLQ вместе с исходным содержимым.

## Аудит и мониторинг

После ответа `/predict` или `/simple_predict` FastAPI добавляет строку в `logs/predictions.jsonl` через `BackgroundTasks`. Если процесс перезапустится до завершения записи, строка аудита может потеряться. Для задач модерации используем транзакцию с outbox, чтобы после перезапуска можно было продолжить доставку.

```bash
python -m jobs.moderation_monitor
```

Монитор дописывает одну строку JSON в `logs/moderation_monitor.log`. В ней число и возраст ожидающих задач и неотправленных событий, число ошибок за последний час и флаг `alert` для задачи, ожидающей дольше 10 минут. При недоступной БД он пишет `ok: false`. Параллельный запуск сразу завершается.

Для запуска каждые пять минут на Linux или macOS выполните `mkdir -p logs`, подставьте абсолютный путь к проекту в `jobs/crontab.example` и добавьте строку в `crontab -e`.

## Тесты

Запустите PostgreSQL через `docker compose up -d --wait postgres` и выполните `python -m pytest -q`. Интеграционные фикстуры создают временную схему PostgreSQL, применяют миграции и удаляют свою схему после прогона. Kafka в тестах подменяется моками.
