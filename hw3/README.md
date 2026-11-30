# Сервис модерации объявлений

Сервис возвращает JSON `true`, если в объявлении есть нарушение, и `false`, если его нет. По текущему правилу нарушение есть у неверифицированного продавца, который разместил объявление без изображений.

`POST /predict` принимает данные объявления в JSON. `GET /simple_predict?item_id=123` принимает один параметр в URL и получает данные объявления и продавца из PostgreSQL одним запросом. Обе ручки используют одно правило предсказания.

Идентификатор должен быть положительным целым числом в диапазоне PostgreSQL `bigint`. Ошибка входных данных возвращает HTTP 400. Если объявление отсутствует, `/simple_predict` возвращает HTTP 404. При внутренней ошибке сервис возвращает HTTP 500 и записывает подробности в лог.

В базе есть таблицы `users` и `items`. Идентификаторы выдаёт PostgreSQL. Внешний ключ `items.seller_id` связывает объявление с продавцом. Функции `create_user` и `create_item` создают записи и возвращают их идентификаторы.

## Запуск

Из папки `hw3` выполните команды. Для запуска нужны Python 3.12 и Docker Compose.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps yandex-pgmigrate==1.0.13
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev main.py
```

Зависимости мигратора уже установлены из `requirements.txt`. Флаг `--no-deps` позволяет использовать установленный `psycopg2-binary` без сборки драйвера из исходников.

Сервис и тесты по умолчанию подключаются к базе `hw` на порту 5435. Для другой базы задайте `DATABASE_URL` и передайте этот же URL в `pgmigrate -c "$DATABASE_URL" -d db -t latest migrate`.

Чтобы проверить сервис вручную, добавьте тестового продавца и объявление без фотографий.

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

Подставьте выданный идентификатор вместо `123`. Для этого объявления ответ будет `true`.

```bash
curl 'http://127.0.0.1:8000/simple_predict?item_id=123'
```

## Тесты

Запускайте тесты из папки `hw3` после запуска PostgreSQL и применения миграции.

```bash
python -m pytest -q
```

Фикстуры создают продавцов и объявления с новыми идентификаторами и удаляют свои записи после каждого теста. Тесты проверяют оба ответа предсказания, валидацию идентификатора, отсутствующее объявление, создание записей и связь между таблицами.
