# TripGo — Trip Service

Сервис создаёт и завершает поездки, сохраняет координаты и возвращает маршрут.
Поездки без свежих координат опрашиваются через Push Service. Данные и история
статусов хранятся в PostgreSQL. Контракты API описаны в
[OpenAPI](contracts/openapi/trip-service.openapi.yaml) и [Protobuf](contracts/proto/trip/v1/trip_service.proto).

## Запуск

Нужны Go 1.26.2+, Make, Docker, `protoc` (генерация проверена на 33.2) и
[tripgoctl](https://github.com/course-go-autumn-2026/course-infra#установка).
Из корня чистого checkout:

```bash
tripgoctl cluster start       # если кластер ещё не запущен
tripgoctl environment start   # окружение ЛР4 из environment.toml
tripgoctl connect             # адреса БД, Push, коллектора и веб-интерфейсов
make generate
make migrate-status
make migrate
make run
```

`make run` собирает `bin/trip-service` и запускает его с `-local-env`.
Приоритет настроек: окружение процесса → `.env` → `.env.example`.
Проверьте, что переменные процесса не перекрывают адреса текущей ЛР4 значениями
от другой работы. `.env` создаёт tripgoctl; заменять его примером не нужно.
Dotenv читается как данные. Без `-local-env` используется только окружение процесса.

Миграции при старте сервиса не применяются. `make migrate-status` показывает
состояние, `make migrate` применяет недостающие up, `make migrate-down` откатывает
одну миграцию с удалением её структур и данных. Откаты проверяйте на отдельной БД.

## Настройки

Параметры из таблицы обязательны. `.env.example` содержит значения по умолчанию.
Пустые адреса нужно получить из `.env` текущего окружения tripgoctl.

| Переменная | Default / назначение |
|---|---|
| `HTTP_ADDR` | `:8080` |
| `GRPC_ADDR` | `:9091` |
| `LOG_LEVEL` | `info`; также debug, warn, error |
| `SHUTDOWN_TIMEOUT` | `10s`, общий бюджет остановки всех компонентов |
| `HTTP_READ_TIMEOUT` | `10s` |
| `HTTP_READ_HEADER_TIMEOUT` | `5s`, не больше READ_TIMEOUT |
| `HTTP_WRITE_TIMEOUT` | `10s` |
| `HTTP_IDLE_TIMEOUT` | `60s` |
| `DATABASE_URL` | PostgreSQL из `.env` ЛР4 |
| `DATABASE_MAX_CONNS` / `DATABASE_MIN_CONNS` | `10` / `2`, диапазоны `1..64` / `0..64`, минимум не выше максимума |
| `DATABASE_MAX_CONN_LIFETIME` | `30m`, больше CONNECT_TIMEOUT |
| `DATABASE_CONNECT_TIMEOUT` | `5s`, подключение и стартовый Ping |
| `DATABASE_QUERY_TIMEOUT` | `3s`, меньше WRITE_TIMEOUT |
| `OTEL_SERVICE_NAME` | `trip-service` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес коллектора из `.env` ЛР4 |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf`; также grpc |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace=tripgo,deployment.environment=local` |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on`; также parentbased_always_off, always_on, always_off |
| `POSITION_CHECK_INTERVAL` | `30s`, период опроса и повторных запросов |
| `POSITION_STALE_AFTER` | `60s`, в целых микросекундах |
| `POSITION_WORKERS` | `4`, диапазон `1..128` |
| `POSITION_QUEUE_SIZE` | `100` ожидающих задач |
| `POSITION_SCAN_BATCH_SIZE` | `100` строк |
| `PUSH_GRPC_ADDR` | адрес Push в формате `host:port` из `.env` ЛР4 |
| `PUSH_REQUEST_TIMEOUT` | `1s` |
| `BROKER_BROKERS` | адреса Kafka из `.env` ЛР4, через запятую |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | `trip-service` |
| `BROKER_PUBLISH_TIMEOUT` | `1s`, бюджет одной отправки в Kafka или одного коммита оффсета |

Длительности и размеры очереди и порции положительные, адреса проверяются на
старте. Параметр `pool_min_idle_conns` в `DATABASE_URL` задаёт минимум свободных
подключений от `0` до `DATABASE_MAX_CONNS` включительно, по умолчанию `0`.
Интервал `pool_health_check_period` в `DATABASE_URL` должен быть положительным.
Необязательные `OTEL_BSP_MAX_QUEUE_SIZE` и `OTEL_BSP_MAX_EXPORT_BATCH_SIZE`
принимают целые от `1` до `65536`. По умолчанию SDK использует `2048` и `512`.
Телеметрия идёт по OTLP в коллектор, затем в Prometheus/Grafana и Jaeger.
Ссылки выводит `tripgoctl connect`. Недоступный коллектор не блокирует ready.

## HTTP и хранение

- `POST /api/v1/trips` → 201 с Location; `GET /api/v1/trips/{tripId}` и
  `POST /api/v1/trips/{tripId}/finish` → 200.
- `POST /api/v1/trips/{tripId}/positions` → 201 с точкой;
  `GET /api/v1/trips/{tripId}/positions` → 200 с `{"positions":[...]}`.
- Проверяются UUID, обязательные поля, координаты, RFC 3339 и `recorded_at`
  максимум на минуту в будущем. Неизвестные поля, null, лишний JSON и тело
  больше 1 MiB отклоняются. GET и finish требуют пустого тела.
- Ошибки: 400 invalid_request, 404 trip_not_found, 409 driver_busy/trip_completed,
  500 internal_error; формат `application/problem+json` без внутренних деталей.
- `/health` → 200; `/ready` → 200 или 503 после Ping с таймаутом.

Сохранение точки и обновление максимального `last_position_at` атомарны через
TxManager. Условный UPDATE активной поездки и finish блокируют одну строку:
завершённая поездка не примет точку из-за устаревшей проверки в Go. Опоздавшие
точки сохраняются, последнее время не уменьшается. Маршрут отсортирован по
`recorded_at, id`; пустой маршрут — массив `[]`, завершённый доступен для чтения.

Зависимости собираются в `internal/container`; интерфейсы объявлены у потребителей:

```text
cmd/trip-service           конфигурация, запуск, сигналы
internal/http             обработчики, валидация OpenAPI, Problem, health/ready
internal/usecase, domain   операции и правила поездок/координат
internal/repository       параметризованные SQL-запросы
internal/worker/positions  сканер, приоритетная очередь, пул
internal/gateway/push      gRPC-клиент Push Service
internal/infra            TxManager и OpenTelemetry
api, migrations           generated API и goose-миграции
```

## gRPC

`tripgo.trip.v1.TripService` обслуживает `CreateTrip`, `GetTrip`, `FinishTrip`,
`AddPosition` и `ListPositions` через те же usecase, что и HTTP.
`ListPositions` с одним `trip_id` возвращает полный маршрут в порядке
`recorded_at, id`. Поля `from`, `to` и `limit` сохранены с номерами из
шаблона. Передача `from`, `to` или ненулевого `limit` даёт `INVALID_ARGUMENT`.

| Ошибка входящего RPC | Код gRPC |
|---|---|
| Ошибка валидации запроса или `ErrInvalidInput` | `INVALID_ARGUMENT` |
| `ErrNotFound` | `NOT_FOUND` |
| `ErrCompleted` | `FAILED_PRECONDITION` |
| `ErrDriverBusy` | `ALREADY_EXISTS` |
| Переполнение буфера подписки | `RESOURCE_EXHAUSTED` |
| Отмена или истечение дедлайна RPC | `CANCELLED` / `DEADLINE_EXCEEDED` |
| Новая подписка во время остановки сервиса | `UNAVAILABLE` |
| Таймаут БД при действующем контексте RPC и остальные ошибки | `INTERNAL` |

Reflection и health можно проверить с помощью `grpcurl`.

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
```

Сервер принимает W3C Trace Context из метаданных gRPC. Логи содержат
`trace_id` и `span_id`. Гистограмма `rpc.server.duration` измеряется в
секундах и содержит метки `rpc.method` и `rpc.grpc.status_code`.

### Подписка на точки поездки

`WatchTripPositions` принимает `trip_id` активной поездки. Каждый подписчик
получает новые точки с ID и временем из БД после коммита `AddPosition`.
У каждой подписки свой буфер на 8 точек. При переполнении её RPC завершается
с `RESOURCE_EXHAUSTED`, остальные подписчики продолжают получать точки.

Для одной поездки `AddPosition` и `FinishTrip` выполняют транзакции и обновляют
буферы подписок по очереди. Точка, сохранённая первой, попадает в буфер до
закрытия подписки. После коммита `FinishTrip` закрывает приём новых точек в
подписки перед публикацией в Kafka. Каждый поток получает до 200 мс на отправку
уже поставленных в буфер точек, после чего завершается штатно. Остановка сервиса
закрывает реестр подписок перед `GracefulStop`, отмена RPC удаляет подписку
клиента. HTTP и gRPC используют одни и те же сценарии добавления точки и
завершения поездки.

## Опрос устаревших поездок

Сканер → ограниченная приоритетная очередь → фиксированные воркеры → Push Service.
Связка запускается после успешного Ping базы и открытия обоих портов.

Push Service вызывается по gRPC через одно соединение с `PUSH_GRPC_ADDR`
на весь процесс. Воркер делает один `SendPush` с типом `REQUEST_POSITION`
и таймаутом `PUSH_REQUEST_TIMEOUT`. HTTP-клиент Push удалён.

На каждом тике сканер читает порции в одной транзакции PostgreSQL с уровнем
`REPEATABLE READ` и режимом `READ ONLY`. Поездки отсортированы по
`(COALESCE(last_position_at, started_at), id)`. Все порции видят один снимок
данных, поэтому запоздалая точка не сдвинет поездку на следующую страницу.
В памяти сканер держит текущую порцию и курсор. На время обхода он занимает
одно соединение с БД в пределах `DATABASE_QUERY_TIMEOUT`.

Воркер забирает самую старую задачу. При заполнении очереди более старая
поездка вытесняет самую свежую. Первый `dropped` завершает обход, следующий
тик снова начинается с первой порции. Поэтому при длительной перегрузке
водители из конца выборки могут ждать несколько тиков и дольше.

После сохранения координаты сервис удаляет ожидающую задачу или отменяет
контекст уже занятого ею воркера. Перед отправкой воркер проверяет в БД статус
поездки и время последней точки. Отмена прерывает и незавершённый gRPC-вызов.
Если Push Service уже принял команду, она может дойти до водителя.

Метрики с префиксом `tripgo.`: `positions.saved`, `stale_checks{result}`,
`stale_checks.rows_read`, `position_requests.queue.size`,
`position_requests.workers.active`, `position_requests{result}` и
`position_requests.duration`. Ошибка повторной проверки в БД увеличивает
`position_requests{result="error"}` и `position_requests.recheck_errors`.
Гистограмма `rpc.client.duration` измеряет длительность `SendPush` в секундах
с метками `rpc.method` и `rpc.grpc.status_code`. Существующий лог ошибки воркера
содержит код gRPC для различения `UNAVAILABLE`, `DEADLINE_EXCEEDED` и
`RESOURCE_EXHAUSTED`. Спан проверки содержит SQL. Отдельный корневой спан
воркера связан с ним через span link, а дочерний спан Push передаёт W3C Trace
Context в gRPC-метаданных.

При старте сервис занимает оба порта до запуска воркера. Ошибка bind приводит
к выходу с освобождением открытых ресурсов. При SIGINT или SIGTERM HTTP и gRPC
параллельно дожидаются текущих запросов через `Shutdown` и `GracefulStop`.
Потоки gRPC `Health/Watch` и reflection обеих версий завершаются в начале остановки.
Consumer прекращает чтение при начале остановки и завершает начатые команды.
После дренирования запросов, команд и очереди выгружается телеметрия, затем
закрываются клиенты Kafka и Push и пул БД. Все шаги используют общий
`SHUTDOWN_TIMEOUT`. По дедлайну HTTP-соединения закрываются, gRPC вызывает
`Stop`, сканер и Push отменяются, а сервис пишет в лог об исчерпании бюджета
и выходит с ненулевым кодом.

## Событие завершения поездки

После успешного коммита общий usecase завершения отправляет `trip.completed`
в `trip.events.v1`. Ключ сообщения — `trip_id`. JSON содержит `event_id`,
`event_type`, `trip_id`, `user_id`, `driver_id`, `price`, `started_at`,
`finished_at` и `occurred_at`. Время сериализуется в UTC. Заголовки
`event_type`, `event_id` и `content-type` содержат тип события, тот же UUID,
что в JSON, и `application/json`. Спан `publish` передаёт W3C Trace Context
через заголовки Kafka.

Сервис запускается без проверки доступности брокеров. Producer использует
один клиент и ждёт подтверждения от синхронных реплик в пределах
`BROKER_PUBLISH_TIMEOUT`, который должен быть строго меньше
`HTTP_WRITE_TIMEOUT - DATABASE_QUERY_TIMEOUT`. После завершения поездки
событие может потеряться при падении процесса между коммитом и отправкой, отказе брокера до записи
или отмене запроса. При таймауте подтверждения запись могла состояться. Клиент поездок
получает HTTP `200` или gRPC `OK`, а ошибка публикации даёт одну запись
`Error` и инкремент `tripgo.events.published{result="error"}`.
`messaging.publish.duration` измеряет длительность публикации в секундах
с меткой `messaging.destination.name`.

После завершения тестовой поездки сообщение можно прочитать через `rpk`.

```bash
rpk topic consume trip.events.v1 --num 1 -X brokers="$BROKER_BROKERS"
```

## Команды создания поездок и DLQ

Группа `trip-service` читает JSON из `trip.commands.v1`. Ключ команды —
`driver_id`. Обязательны `command_id`, `user_id`, `driver_id`, `start_point`,
`end_point`, целочисленная `price` и `issued_at` в RFC 3339.
Неизвестные поля игнорируются. Consumer продолжает W3C Trace Context
из заголовков сообщения спаном `consume`.

PostgreSQL блокирует `command_id` до конца транзакции. Проверка
`processed_commands`, создание поездки с историей и запись в
`processed_commands` проходят в одной транзакции. Лог и метрика создания
появляются после коммита. Повторный `command_id` пропускается, а новая команда
для занятого водителя получает причину `driver_busy`.

Consumer читает до 16 записей за poll. Партиции обрабатываются параллельно,
внутри каждой записи идут по оффсетам. Автокоммит выключен. Оффсет
подтверждается вручную после коммита БД, найденного дубля или подтверждения
записи в DLQ. Если запись в DLQ или коммит оффсета не подтвердились, эта
партиция приостанавливается на 250 мс, остаток её порции отбрасывается,
а чтение автоматически возобновляется с первой неподтверждённой записи.
Другие партиции продолжают обработку. Поэтому запись в DLQ может повториться,
если брокер принял её, а коммит исходного оффсета не состоялся.

Ошибочная команда сразу отправляется в `trip.commands.v1.dlq` с исходными
ключом, телом и заголовками.
Добавляются `dlq.reason`, `dlq.error`, `dlq.original_topic`,
`dlq.original_partition`, `dlq.original_offset` и `dlq.occurred_at` в UTC.
Клиент Kafka допускает батч до 2 МиБ до сжатия для DLQ. Если размер полной
записи всё равно превышает лимит клиента или брокера, сервис отправляет её
частями до 128 КиБ. Ключ части содержит исходные топик, партицию и оффсет.
Чтобы восстановить запись, соберите значения частей одного ключа в порядке
`dlq.fragment_index` от нуля до `dlq.fragment_count − 1`. Получится JSON с
полями `key`, `value` и `headers`. Байтовые поля в нём закодированы в base64,
а исходные заголовки идут в прежнем порядке. Оффсет подтверждается после
записи всех частей. При повторной доставке части можно отличить по ключу и
индексу.

Обработка одной ошибочной команды даёт одну запись `Error`. Метрика
`tripgo.commands.consumed` различает `ok`, `duplicate` и `dlq`.
`tripgo.consumer.lag` показывает суммарное отставание по подтверждённым
оффсетам группы в Kafka. При недоступности брокера сервис пишет предупреждение
и пропускает этот замер, продолжая выгружать остальные метрики.

## Проверки

Нужен golangci-lint 2.14.0. `make generate` собирает версии `protoc-gen-go`
и `protoc-gen-go-grpc` из `go.mod` во временный каталог и передаёт их пути
в `protoc` через `--plugin`. Сгенерированный Go-код лежит в
`internal/generated/trip/v1` и `internal/generated/push/v1`.
Официальный `push.proto` хранится без правок. Параметр `M` задаёт локальный
путь Go-пакета при генерации.

```bash
golangci-lint fmt ./...
go mod tidy
make generate
make generate            # повтор не должен менять generated-файлы
go build ./...
go vet ./...
make test                # -race -count=2; coverage: bin/coverage.out
make lint                # обычная и integration-сборки
make test-integration    # Docker: отдельный PostgreSQL 17.6, -race -count=2
git diff --check
```

Unit-тесты используют gomock, управляемое время/тикер, in-memory OTel и goleak.
Интеграционные тесты проверяют rollback, гонки finish/координата, HTTP и фоновые
компоненты. Testcontainers применяет и откатывает миграции только на временной БД;
`.env` и данные tripgoctl не используются. Тест EXPLAIN загружает 9000 поездок,
делает ANALYZE и проверяет естественный index scan с продолжением. Его SQL,
параметры и планы сохраняются в игнорируемом `bin/lab03-evidence/explain/`.

Для Kafka → PostgreSQL передайте адрес тестового брокера через
`TRIPGO_TEST_BROKERS` при запуске `make test-integration`. Тест создаёт
собственные топики и группу с уникальными именами и удаляет их по завершении.
