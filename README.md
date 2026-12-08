# ShopFlow

ShopFlow обробляє замовлення через Saga. Orders координує Catalog і Payments, а Notifications фіксує надсилання листа про підтвердження або скасування. Стек: Python 3.12, FastAPI, SQLAlchemy (async), Alembic, PostgreSQL, RabbitMQ, Redis, OpenTelemetry, Jaeger, Prometheus.

```mermaid
flowchart LR
    User[Клієнт] -->|HTTP| Gateway
    Gateway --- Redis[(Redis<br/>rate limit)]
    Gateway -->|JWT, JWKS| Identity
    Gateway -->|HTTP| Orders
    Gateway -->|HTTP, service token| Catalog
    Gateway -->|HTTP, service token| Payments

    subgraph PG[PostgreSQL: окрема БД і користувач на сервіс]
        IdentityDB[(identity)]
        OrdersDB[(orders)]
        CatalogDB[(catalog)]
        PaymentsDB[(payments)]
        NotificationsDB[(notifications)]
    end
    Identity --- IdentityDB
    Orders --- OrdersDB
    Catalog --- CatalogDB
    Payments --- PaymentsDB
    Notifications --- NotificationsDB

    Orders <-->|outbox → relay, consumer → inbox| RabbitMQ
    Catalog <--> RabbitMQ
    Payments <--> RabbitMQ
    RabbitMQ --> Notifications

    Orders & Catalog & Payments & Notifications & Gateway & Identity -.->|OTLP| Jaeger
    Prometheus -.->|/metrics| Orders & Catalog & Payments & Notifications
```

Кожен сервіс з брокером працює як чотири процеси з одного образу: API, `consumer` (брокер → Inbox), `worker` (Inbox → зміна стану + Outbox в одній транзакції) та `relay` (Outbox → брокер). У RabbitMQ кожен сервіс має власного користувача і пише лише в exchange тих сервісів, яким шле команди. Наприклад, Notifications не може надіслати нічого в Payments ні через HTTP, ні через брокер.

## Запуск

Потрібен Docker із Compose v2. З кореня репозиторію:

```sh
cp .env.example .env
docker compose up --build -d --wait
docker compose exec catalog python -m app.seed
```

Перший рядок необовʼязковий: без `.env` діють ті самі типові значення. Міграції застосовуються під час запуску. Остання команда додає демо-товари 1 і 2 та два склади. Каталог із цінами та вільними залишками відкритий без токена: `GET /catalog/products` і `GET /catalog/products/{id}`.

| Інтерфейс | Адреса | Доступ |
|---|---|---|
| Gateway OpenAPI | <http://localhost:8000/docs> | |
| RabbitMQ | <http://localhost:15672> | `shopflow` / `shopflow_local` |
| Jaeger | <http://localhost:16686> | |
| Prometheus | <http://localhost:9090> | |

Стан контейнерів і журнали:

```sh
docker compose ps --all
docker compose logs -f orders-worker payments-worker
```

Зупинити зі збереженням даних:

```sh
docker compose down
```

Зупинити і стерти дані:

```sh
docker compose down --volumes
```

## Перше замовлення

```sh
BASE=http://localhost:8000
USER_JSON='{"username":"demo","password":"demo-password"}'

curl -s -X POST $BASE/auth/register -H 'Content-Type: application/json' -d "$USER_JSON"

TOKEN=$(curl -s -X POST $BASE/auth/login -H 'Content-Type: application/json' -d "$USER_JSON" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

curl -s -X POST $BASE/orders \
  -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: demo-1" -H 'Content-Type: application/json' \
  -d '{"items":[{"product_id":1,"quantity":2}],"latitude":50.45,"longitude":30.52}'
```

Підстав `order_id` із відповіді:

```sh
curl -s -H "Authorization: Bearer $TOKEN" $BASE/orders/1
curl -s -H "Authorization: Bearer $TOKEN" $BASE/me/orders/1
curl -s $BASE/health/details
```

По черзі це статус з історією saga (для скасованого замовлення ще й `cancellation_reason`), зведені дані (замовлення, платіж, товари) та стан circuit breakers.

`POST /auth/refresh` замінює refresh-токен. Якщо частина сервісів недоступна, `GET /me/orders/{id}` перелічує їх в `unavailable` і повертає `partial: true`.

Ліміти Gateway (sliding window у Redis, спільний для всіх реплік): 100 запитів за хвилину на користувача, з них 10 `POST /orders`; 20 запитів `/auth/*` за хвилину з однієї адреси (`GATEWAY_AUTH_RATE_LIMIT`) проти перебору паролів; 100 запитів до каталогу з однієї адреси. Відповідь `429` містить `Retry-After`.

## Saga замовлення

Усі стрілки між сервісами йдуть через Outbox, RabbitMQ та Inbox.

```mermaid
sequenceDiagram
    autonumber
    actor C as Клієнт
    participant G as Gateway
    participant O as Orders
    participant S as Catalog
    participant P as Payments
    participant N as Notifications

    C->>G: POST /orders + Idempotency-Key
    G->>O: POST /orders
    O-->>C: 202, замовлення PENDING
    O->>S: reserve_stock

    alt залишку не вистачає
        S-->>O: stock.rejected
        Note over O: CANCELLED (insufficient_stock)
    else резерв створено на 15 хв
        S-->>O: stock.reserved
        O->>P: authorize (дедлайн 30 с)
        alt authorize відхилено або 500
            P-->>O: authorization_rejected / failed
            O->>S: release_reservation
            S-->>O: stock.released
            Note over O: CANCELLED з причиною
        else немає відповіді 30 с
            O->>S: release_reservation
            S-->>O: stock.released
            Note over O: CANCELLED (authorization_timeout)
            opt пізній успіх, навіть через години
                P-->>O: payment.authorized
                O->>P: void
                P-->>O: payment.voided
            end
        else авторизовано
            P-->>O: payment.authorized
            O->>S: confirm_reservation
            alt резерв прострочений
                S-->>O: confirmation_rejected
                O->>P: void
                P-->>O: payment.voided
                O->>S: release_reservation
                S-->>O: stock.released
                Note over O: CANCELLED (reservation_unavailable)
            else товар списано
                S-->>O: stock.confirmed
                O->>P: capture (дедлайн 30 с)
                alt capture успішний
                    P-->>O: payment.captured
                    Note over O: CONFIRMED
                    O->>N: order.confirmed.v1
                    N->>N: лист (лог + БД), один раз
                else capture відхилено або таймаут 30 с
                    par повернення товару
                        O->>S: restore_reservation
                        S-->>O: stock.restored
                    and повернення грошей
                        O->>P: compensate_capture
                        alt capture встиг пройти
                            P-->>O: payment.refunded
                        else capture не відбувся
                            P-->>O: payment.voided
                        end
                    end
                    Note over O: CANCELLED після обох компенсацій
                    alt refund відхилено
                        Note over O: CAPTURE_REFUND_REJECTED, ручний розбір
                    end
                    opt пізня відповідь capture
                        P-->>O: payment.captured
                        Note over O: ігнорується, refund уже замовлено
                    end
                end
            end
        end
    end
```

Кожне `CANCELLED` супроводжується подією `order.cancelled.v1` з причиною, і Notifications один раз записує лист про скасування. Резерв без підтвердження Catalog worker знімає сам через 15 хв.

Компенсації не зупиняються на DLQ. Повідомлення, що впало 5 разів (backoff 1, 2, 4, 8 с), потрапляє в DLQ, як і будь-яке інше, але release, restore, void, refund, `compensate_capture` та результати, які їх запускають, далі повторюються автоматично не рідше ніж раз на хвилину. Тому збій Payments чи Catalog затримує повернення товару й грошей, але не зупиняє його. Обґрунтування рішень є в [DECISIONS.md](DECISIONS.md), участь AI — в [AI_LOG.md](AI_LOG.md).

Сервіси перевіряють JWT самі за ключами з JWKS, які кешують на 60 с. Якщо Identity недоступний, уже відомі ключі діють і далі, а наступну спробу оновлення сервіс робить через 5 с. Ротація ключа підпису публікує поточний і попередні чинні відкриті ключі в JWKS:

```sh
docker compose exec identity python -m app.tokens rotate
```

## Тести

Потрібні Docker і Python 3.12 або новіший. Усі команди виконуються з кореня репозиторію.

Один раз створи віртуальне середовище:

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-test.txt
```

Unit, contracts та integration (testcontainers):

```sh
bash tests/run.sh
```

Тільки швидкі тести без Docker:

```sh
bash tests/run.sh -m "not integration"
```

Тести одного сервісу:

```sh
python -m pytest services/orders/tests -v
```

Сценарії збоїв (кілька хвилин) та один окремий сценарій:

```sh
python -m pytest tests/e2e -v
python -m pytest tests/e2e -v -k broker_restart
```

Ширші перевірки JWT, Gateway, DLQ, trace та метрик:

```sh
bash tests/smoke.sh
```

`tests/e2e` і `tests/smoke.sh` запускають власний тимчасовий Compose-проєкт без твого `.env` і видаляють його томи після завершення. Для повного стеку під навантаженням виділи Docker щонайменше 4 ГБ памʼяті.

| Де | Що перевіряється |
|---|---|
| `services/*/tests/test_unit.py` | Доменна логіка кожного сервісу: переходи Saga, таймаути, пізні відповіді, circuit breaker |
| `services/*/tests/test_integration.py` | Справжні PostgreSQL, RabbitMQ і Redis: 200/50, гонка expiry, refresh reuse, Idempotency-Key, refund, дублі, rate limit двох реплік |
| `tests/common/` | Спільний пакет: DLQ і автоматичні повтори, цикл воркера, JWKS під час недоступності Identity |
| `tests/broker/` | Права RabbitMQ: кожен сервіс пише лише туди, куди дозволено |
| `tests/contracts/` | Сумісність подій зі збереженими JSON Schema |
| `tests/e2e/` | Happy path, 500 authorize, `kill` Orders, рестарт брокера, дубль callback, 200/50, пізній успіх, 500 на capture |

Новий тип повідомлення додай у `shopflow_common/contracts.py` і збережи схему командою `python tests/contracts/update_schemas.py`. Наявні схеми не перезаписуються: несумісна зміна вимагає нової версії `.vN`.

Точні версії залежностей зафіксовані в `constraints.txt`. Їх використовують і образи, і тести. Права RabbitMQ задає `infra/rabbitmq/definitions.json`; після зміни пароля чи прав перегенеруй його командою `python infra/rabbitmq/generate_definitions.py`.

Команди для перевірки Outbox, DLQ та застряглої Saga зібрані в [runbook](docs/runbook.md).

## Трасування

Gateway повертає `X-Trace-Id` у відповіді на `POST /orders`. Знайди цей ідентифікатор у Jaeger на <http://localhost:16686>. Orders переносить контекст у Outbox. Relay передає його в заголовках RabbitMQ, а споживачі зберігають його в Inbox. Пошук за `trace_id` у JSON-логах звʼязує записи з тією самою трасою.

- [Jaeger · успішне замовлення до Notifications](docs/traces/confirmed.png)
- [Jaeger · відмова capture: паралельне повернення товару і грошей, лист про скасування](docs/traces/cancelled.png)

Усі шість API мають `/health/live` та `/health/ready`. Readiness у Orders, Catalog, Payments і Notifications перевіряє власну БД та RabbitMQ, в Identity — БД, у Gateway — Redis. Prometheus збирає `/metrics` чотирьох сервісів, які обробляють повідомлення. Приклади запитів є в [runbook](docs/runbook.md).

## HTTP-команди Payments

Внутрішній сервіс приймає `POST /payments/authorize`, `/payments/capture`, `/payments/void` та `/payments/refund` із сервісним токеном Orders зі scope `payments:write` та заголовком `Idempotency-Key`. Тіло містить `order_id`, `operation_id` (UUID) та `amount_minor`. Для другого й наступних часткових refund передай також `sequence` (4, 5, …). Перша команда refund має номер 3.

Відповідь `202` із `order_id` та `operation_id` означає, що команда збережена в Payments Inbox. Воркер застосовує фінансову операцію та створює подію результату. Повтор ключа тим самим клієнтом повертає збережену відповідь. Другий authorize, capture чи void того самого замовлення з іншим `operation_id` отримує `422`. Зміна команди під тим самим ключем повертає `422`. Поточний результат можна прочитати через `GET /payments/{order_id}` із правом `payments:read`.

Для сценарію пізнього capture задай `PAYMENTS_CAPTURE_TIMEOUT_PERCENT` від 0 до 100 і створи `payments-worker` заново командою `docker compose up -d payments-worker`. За замовчуванням значення 0. Для вибраних успішних списань Payments зберігає подію в Outbox з часом публікації через 40 секунд. Це перевищує 30-секундний дедлайн Orders. Інші готові повідомлення relay може доставити раніше. Час публікації зберігається в БД разом із фінансовим результатом.

Для перевірки дублів задай `PAYMENTS_DUPLICATE_CALLBACK_PERCENT` від 0 до 100 і застосуй налаштування командою `docker compose up -d payments-relay`. За замовчуванням дублювання вимкнене. За значення 100 кожна платіжна відповідь для Orders надходить двічі. Копія має власний `message_id`, а її `operation_id`, тип і вміст збігаються з оригіналом. Relay відмічає Outbox-запис опублікованим після підтвердження обох публікацій від RabbitMQ.

`PAYMENTS_AUTHORIZE_TIMEOUT_PERCENT` так само затримує на 40 секунд відповідь authorize. Orders звільняє резерв і скасовує замовлення, а після пізнього успіху робить void. Застосуй через `docker compose up -d payments-worker`.

Для помилки під час авторизації задай `PAYMENTS_AUTHORIZE_500_PERCENT` від 0 до 100 (типово 0) і застосуй налаштування командою `docker compose up -d payments payments-consumer`. У цьому сценарії мок гарантовано відмовляє **до** блокування коштів. Під час першого прийняття команди Payments зберігає це рішення в Inbox. HTTP-клієнт отримує `500` з причиною `authorization_provider_error`. Повтор ключа повертає збережену помилку. Воркер записує FAILED і `payment.authorization_failed.v1` в одній транзакції. Для команд, прийнятих через RabbitMQ, результат доступний через ту саму подію. Orders звільняє резерв і записує причину скасування в історію Saga.

`PAYMENTS_OPERATION_500_PERCENT` задає частку спроб capture, void і refund, які мок завершує помилкою 500 до виконання операції. Воркер повторює їх із backoff, після пʼяти невдач команда потрапляє в DLQ Payments. Якщо capture не пройшов за 30 с, Orders відкочує замовлення. Компенсації (void, refund, `compensate_capture`) після DLQ і далі повторюються автоматично. Застосуй через `docker compose up -d payments-worker`.

Затримку відповідей Payments можна налаштувати так:

```sh
PAYMENTS_LATENCY_P50_MS=250 PAYMENTS_LATENCY_P99_MS=800 docker compose up -d payments-worker
```

Значення задають у мілісекундах, `0 ≤ p50 ≤ p99`. Обидва за замовчуванням дорівнюють нулю. Для цього моку половина результатів має затримку p50, від 50-го до 99-го перцентиля вона лінійно зростає до p99, а останній відсоток має затримку p99. Воркер зберігає обраний час публікації у `outbox.publish_after` разом із результатом. Для сценарію таймауту capture діє мінімальна затримка у 40 секунд. Час у чергах, опитування relay та доставка додаються до змодельованої затримки. HTTP-квитанція 202 повертається після прийняття команди.
