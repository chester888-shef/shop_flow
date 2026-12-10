# Runbook ShopFlow

## Зростає Outbox backlog

Перевір стан брокера та журнали relay. Приклад для Orders.

```sh
docker compose ps rabbitmq orders-relay orders-consumer
docker compose logs --tail=100 orders-relay
docker compose exec rabbitmq rabbitmq-diagnostics -q check_port_connectivity
docker compose exec postgres psql -U shopflow_orders -d orders -c \
  'SELECT destination, count(*), min(created_at) FROM outbox WHERE published_at IS NULL GROUP BY destination;'
```

Якщо relay повідомляє про недоступний маршрут (`NOT_FOUND`, повернене повідомлення), перевір, що брокер завантажив визначення: `docker compose exec rabbitmq rabbitmqctl list_bindings`. Кожен сервіс має exchange `<service>.in` і черги `commands`, `dlq`, `rejected`. `ACCESS_REFUSED` означає, що сервіс пише туди, куди не має права. Права задає `infra/rabbitmq/definitions.json`; після його зміни запусти `python infra/rabbitmq/generate_definitions.py` і `docker compose restart rabbitmq`. Після відновлення брокера relay дочитає збережені записи.

## Є повідомлення в DLQ

```sh
SERVICE=orders
docker compose exec "$SERVICE" python -m app.dlq list
docker compose logs --tail=100 "$SERVICE-worker"
MESSAGE_ID=00000000-0000-0000-0000-000000000000
docker compose exec "$SERVICE" python -m app.dlq replay "$MESSAGE_ID"
```

Встанови `SERVICE` у `orders`, `catalog`, `payments` або `notifications`. Заміни `MESSAGE_ID` на ID з виводу `list`. Перед `replay` усунь причину помилки з поля `error`. `list` показує невирішені повідомлення з Inbox. Черга `<service>.dlq` у RabbitMQ зберігає повідомлення про відмову. Replay повторно активує наявний Inbox і зберігає оригінальний `message_id`.

Компенсації (release, restore, void, refund, `compensate_capture`) і результати Payments для Orders повторюються самі. У `list` для них заповнене `auto_redrive_at`, тобто час наступної спроби. Такий запис зникне зі списку, щойно причину усунуть. `replay` лише запускає спробу раніше. Записи з `auto_redrive_at: null` чекають на ручний `replay`.

### Повідомлення, які не вдалося прийняти

Невалідні повідомлення після 5 спроб переносяться в чергу `<service>.rejected`. Метрика — `shopflow_broker_rejected`.

```sh
SERVICE=orders
docker compose exec "$SERVICE" python -m app.dlq rejected
docker compose logs --tail=100 "$SERVICE-consumer"
docker compose exec "$SERVICE" python -m app.dlq requeue "$MESSAGE_ID"
```

`requeue` має сенс лише після виправлення consumer. Інакше повідомлення знову опиниться в цій черзі.

## Saga довго лишається PENDING

```sh
docker compose exec postgres psql -U shopflow_orders -d orders -c \
  'SELECT order_id, step, expected_operation_id, authorization_deadline_at, capture_deadline_at FROM order_sagas WHERE order_id = 42;'
docker compose logs --tail=100 orders-worker catalog-worker payments-worker
```

Знайти всі замовлення без руху понад 5 хвилин:

```sh
docker compose exec postgres psql -U shopflow_orders -d orders -c \
  "SELECT o.id, s.step, o.created_at FROM orders o JOIN order_sagas s ON s.order_id = o.id WHERE o.status = 'PENDING' AND o.created_at < now() - interval '5 minutes' ORDER BY o.created_at;"
```

| `step` | Кого чекаємо | Що зробити |
|---|---|---|
| `AWAITING_RESERVATION`, `AWAITING_STOCK_CONFIRMATION`, `AWAITING_STOCK_RELEASE`, `AWAITING_STOCK_RESTORE` | Catalog | `docker compose restart catalog-consumer catalog-worker catalog-relay`, потім перевірити DLQ Catalog |
| `AWAITING_AUTHORIZATION`, `AWAITING_CAPTURE`, `AWAITING_VOID`, `AWAITING_CAPTURE_COMPENSATION` | Payments | `docker compose restart payments-consumer payments-worker payments-relay`, потім перевірити DLQ Payments |
| `STOCK_RELEASE_REJECTED`, `STOCK_RESTORE_REJECTED` | Ручний розбір | Звірити `reservation` у Catalog з історією saga. Статуси в БД вручну не міняти без цієї звірки |
| `CAPTURE_REFUND_REJECTED` | Ручний розбір | Payments відхилив refund, бо частину суми вже повернули іншим refund. Перевір операції: `GET /payments/{order_id}` або `SELECT kind, status, amount_minor FROM paymentoperation WHERE order_id = 42` у БД `payments`. Решту поверни через `POST /payments/refund` з наступним `sequence`, потім закрий замовлення командою нижче |

Закрити замовлення з `CAPTURE_REFUND_REJECTED` після ручного refund:

```sh
docker compose exec orders python -m app.resolve 42
```

Команда питає Payments, скільки списано і скільки вже повернуто. Лише коли повернуто все, замовлення стає `CANCELLED`, а клієнт отримує лист. Якщо ні, вона виводить `Not changed` з причиною й нічого не міняє.

Ці три кроки рахує метрика `shopflow_sagas_manual_review{step=...}`: будь-яке значення понад 0 є приводом для алерту.

Скасоване через таймаут authorize замовлення вже має статус `CANCELLED`. Якщо Payments відповість успіхом пізніше, saga сама зробить void. Перевірити, що гроші не утримано:

```sh
docker compose exec postgres psql -U shopflow_payments -d payments -c \
  "SELECT kind, status FROM paymentoperation WHERE order_id = 42;"
docker compose exec postgres psql -U shopflow_orders -d orders -c \
  'SELECT timed_out_authorization_id, late_authorization_void_id FROM order_sagas WHERE order_id = 42;'
```

Обидва ID порожні: результат authorize отримано і, якщо треба, void виконано. Якщо `timed_out_authorization_id` заповнений, Orders досі чекає відповіді Payments.

Підстав ID замовлення. За `step` і `expected_operation_id` визнач команду або відповідь, яку чекає Orders. Перевір Inbox і Outbox відповідного сервісу та наявність відмови в DLQ Orders. Статус `CANCELLED` фіксує Saga після підтвердження компенсацій.

## Метрики й доступність

У Prometheus запит `shopflow_outbox_backlog` показує неопубліковані записи по сервісах. `shopflow_dlq_unresolved` показує кількість повідомлень, що досі потребують replay. За `up{job="shopflow"}` перевір, чи Prometheus узагалі отримує свіжі дані.

`shopflow_sagas_completed_total` показує завершені Saga за результатом, `shopflow_sagas_manual_review` — Saga, що потребують оператора. Середній час завершеного кроку у секундах за останні 5 хвилин можна отримати запитом:

```promql
rate(shopflow_saga_step_duration_seconds_sum[5m])
/
rate(shopflow_saga_step_duration_seconds_count[5m])
```

Orders рахує тривалість із збереженої історії переходів. Вартість збору зростає разом з історією. Якщо це сповільнить запити до БД, варто вести агрегати під час запису переходів.
