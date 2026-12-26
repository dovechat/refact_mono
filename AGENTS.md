# AGENTS.md — карта проекта DChat (refact_mono)


Файл для ИИ-агентов и новых разработчиков. Описывает только то, что есть в репозитории
сейчас. При изменении архитектуры, портов, топиков Kafka или структуры каталогов этот файл
обновляется в том же коммите.

## Что это

DChat — мультитенантный SaaS для общения с клиентами через мессенджеры. Монорепозиторий
из нескольких FastAPI-сервисов, которые собираются из общих каталогов с кодом.

Интеграция с CRM (AmoCRM, Bitrix24) вынесена в отдельный сервис crm. Каталога `crm` в этом
репозитории нет. Остались общие `models/crm.py`, `repo/crm_repo.py`, контракт
`core/crm_contract.py` и клиентская часть в сервисе chat (см. раздел про CRM).

## Сервисы

- `account` — тенанты, участники, линии, каналы, биллинг, уведомления, VK OAuth, вебхуки.
  Порт 8071 (docker-compose). Запуск: `python3 -m app.api.main`.
- `auth` — авторизация, JWT, приглашения. Вынесен из account в отдельный сервис.
  Порт 8073.
- `chat` — диалоги и сообщения: REST, WebSocket, вебхуки каналов, продюсер и консьюмеры
  Kafka. Порт 8001.
- `admin` — админка: дашборд, тенанты, линии, пользователи, биллинг, инстансы. Порт 8072.
- `tg_connector` — Telegram через Telethon (пользовательские аккаунты, пул клиентов,
  QR-вход, отправка, правка и удаление сообщений), общается с chat через Kafka и HTTP с
  внутренним токеном. Порт 8000.
- `notification` — вызов, репозиторий и сервис уведомлений (общий код, не отдельный
  контейнер).
- `airflow` — DAG-и: `billing_dag`, `expire_dag`, `low_balance_dag`, `trial_expire_dag`,
  `delete_vk_dag`, `dump_dag`, `amo_token_refresh`.
- `kafka` — docker-compose с zookeeper, kafka и kafka-init.

## Общий код (лежит в корне, копируется в каждый образ)

- `core` — config, database, redis, security, dependencies, invite_tokens, revocation,
  log_mask, metrics, `crm_contract.py`.
- `infra` — crypto, email (sender и html-шаблоны), sms, utils.
- `models` — SQLAlchemy-модели: billing, crm, lines, messages, notifications, tenants.
- `repo` — репозитории; базовый класс `BaseRepository` в `repo/base.py`.
- `schemas` — общие pydantic-схемы: auth, chat, line, tenant.
- `services` — общие сервисы: billing, cleanup, line, storage, tenant.
- `api` — `app_start.py` (фабрика FastAPI-приложения `start(...)`), общие роутеры
  `lines.py` и `tenant.py`.
- `alembic` и `alembic.ini` — одна общая миграция (`ef79c4334bdb_init.py`), запуск из корня.

Одноимённые файлы лежат и в корне, и внутри сервисов (`billing_repo.py`, `line_repo.py`,
`tenant_repo.py`, `permission_repo.py`, `line_service.py`, `billing_service.py`). Перед
правкой такого файла надо определить, какой из них реально импортирует сервис.

## Как устроено внутри сервиса

- Слои: `api` (роутеры) -> `services` -> `repositories`. Зависимости в chat собирает dishka:
  провайдеры в `chat/app/core/di.py` (`ChatProvider`, `container`). В роутах `@inject` и
    `FromDishka[X]`, в консьюмерах `async with di.transaction() as rc` и `rc.get(X)`. Роуты
  chat (`chat/app/api/v1/chat.py`, `webhooks.py`) обёрнуты в `Depends(chat_transaction)`
  (`chat/app/core/uow.py`): commit при успехе, rollback при исключении. Сессия `AsyncSession`
  в chat без автокоммита (`ChatProvider.provide_session`). UnitOfWork (`core/uow.py`)
  используется в admin и account. Роутеры account обёрнуты в `Depends(account_transaction)`
  (`account/app/core/uow.py`), сессия account без автокоммита (`AccountProvider.provide_session`).
  В tg_connector зависимости собираются через `tg_connector/app/core/di.py` (`TgConnectorProvider`),
  сессия без автокоммита (`TgConnectorProvider.provide_session`), роутеры обёрнуты в
  `Depends(tg_connector_transaction)` (`tg_connector/app/core/uow.py`), фоновые задачи используют
  `di.transaction()`.
- Образы собираются из корня репозитория: Dockerfile копирует `core`, `infra`, `models`,
  `repo`, `schemas`, `services`, `alembic` и каталог сервиса. В docker-compose весь корень
  монтируется в `/mono`, `PYTHONPATH=/mono`, рабочий каталог `/mono/<сервис>`.
- Один общий `.env` в корне репозитория (шаблон `.env.example`), подключается через
  `env_file: ../.env`.
- Зависимости: у каждого сервиса свой `pyproject.toml` и `poetry.lock`, Python 3.12;
  в `account` лежит ещё и `uv.lock`.
- Сеть docker: внешняя `account_dchat_net`, создаётся заранее. Postgres (`postgres-dchat`)
  и Redis поднимаются в compose сервиса account.

## Kafka

Адрес брокера из контейнеров: `KAFKA_BOOTSTRAP_SERVERS=kafka:9093`.

Топики, которые создаёт `kafka-init` (1 партиция): `default-retry`, `main`,
`telegram_user_retry`, `telegram_bot_retry`, `whatsapp_green_retry`, `waba_retry`,
`vk_retry`, `crm_events`, `crm_events_dlt`. С 3 партициями: `telegram_bot_outgoing`,
`telegram_bot_incoming`. Остальные `*_outgoing` из `CHANNEL_TOPICS` в kafka-init не
перечислены.

Продюсер chat: `chat/app/core/kafka_producer.py`, класс `KafkaEventProducer`.
`acks="all"`, отправка через `send_and_wait`, ключ сообщения — `conversation_id`
(порядок событий диалога сохраняется), для апдейтов бота ключ — `chat_id`.

Консьюмеры chat (отдельные контейнеры из образа `chat:1`): `incoming_consumer`,
`bot_incoming_consumer`, `outgoing_consumer`, `dlt_consumer`, а также `retry-consumer`
(тот же `outgoing_consumer` с `KAFKA_TOPICS` из retry-топиков). Слушатели
`GreenWhatsAppListener`, `WabaListener`, `VkListener` и подписчик Redis Pub/Sub стартуют
внутри процесса chat в `lifespan` (`chat/app/api/main.py`).

## Каналы (chat/app/senders)

Фабрика `factory.py`, базовый класс `base.py`, реализации: `telegram_bot`, `telegram_user`,
`vk`, `waba`, `whatsapp_green`. Telegram-аккаунты пользователей обслуживает `tg_connector`,
а не chat.

## CRM в chat

- Флаг `CRM_ENABLED` (по умолчанию выключен), `chat/app/core/crm_flag.py`.
  `get_crm_client()` возвращает `None`, пока флаг выключен, и тогда вызовы
  `send_to_crm`, `edit_to_crm`, `delete_from_crm` в консьюмерах и сервисах пропускаются.
- `CrmClient` (`chat/app/services/crm_client.py`) публикует события `send`, `edit`,
  `delete` в топик `crm_events` и ответа не ждёт. Ошибка публикации логируется и
  не прерывает обработку сообщения.
- Внутренние ручки `chat/app/api/v1/chat.py`: `/internal/crm-outgoing`,
  `/internal/crm-delete`, `/internal/crm-edit`, `/internal/crm-message`,
  `/internal/crm-robot-send`. Все закрыты `require_crm_enabled` (при выключенном флаге
  отвечают 404) и `require_internal_token` (заголовок `X-Internal-Token`,
  переменная `INTERNAL_API_TOKEN`).
- В БД chat хранится `crm_chat_id` в диалогах и `crm_message_id` в `raw_content` сообщения.

## Тесты

В каждом сервисе есть `pytest.ini` и каталог `tests` (`unit`, `integration`, `security`).
В chat настройки: `pythonpath = .`, `asyncio_mode = auto`. Тесты запускает владелец
репозитория, агент только правит код.

## Правила для агентов

САМЫЕ ГЛАВНЫЕ ПРАВИЛА!!!
никогда не писать никакого текста не несущего важного смысла, ничего того, что я знаю сам! 
все сообщения должны не превышать 200 букв в тексте, исключая код и настройки. 
Перед затратными на токены операциями - поиск, клон репы с git и тд - спрашивать у меня разрешения. 
Следить за объемом потраченных токенов, при приближении к 80% выдавать предупреждение, 
чтоб я успел истребовать контекст для перехода в новый чат.
В начале работы спрашивать, надо ли клонировать репозиторий. 
На вопросы вроде "ты можешь ", "правда ли" и любые другие, на которые очевидно нужно простое
подтверждение, отвечать "да" или "нет". Лучше я доспрошу лишний раз, чем ты раскатаешь 
очередную портянку в 3 километра.

Если задача охватывает область целиком ("весь chat", "все ручки", "все сервисы"), сначала
найти grep-ом все места в этой области и сделать всё за один проход. Не дробить работу на
этапы и не возвращаться к ней частями, если я сам не просил этапы.

ОСТАЛЬНЫЕ ПРАВИЛА
- Не придумывать имена файлов, классов, методов, эндпоинтов и переменных: брать только то,
  что есть в коде. В каждой ссылке на код указывать путь, класс и метод.
- Не переименовывать и не рефакторить ничего сверх запрошенного.
- Не запускать тесты и не писать их запуск в задачах.
- Логирование исключений во всём новом коде с `try/except` в таком формате (две пустые
  строки сверху и снизу):
  `"\n\n !!! --- ERROR --- !!! <path> <Class>.<method> <what failed> e=<exception>\n\n"`.
- Строки кода не длиннее 100 символов, включая тексты промптов и строковые литералы.
- Использовать актуальные стабильные API и версии (например, `asyncio.TaskGroup`
  вместо `gather`), без устаревших подходов.
- Тексты интерфейса пишутся на русском.
- Никаких пакетных изменений кода из CLI (sed -i, массовая замена, скрипты по многим файлам). 
Правки только вручную или целыми файлами с полной заменой файла тоже вручную.