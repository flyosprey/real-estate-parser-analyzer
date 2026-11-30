# Real Estate Parser & Analyzer

Локальний пайплайн для збору оголошень про продаж будинків у Вінниці та в межах 30 км по прямій від налаштовуваної точки. OLX є першим джерелом. Окремі будинки відбиратимемо з нормалізованих даних за типом об’єкта.

## План реалізації

| Крок | Робота | Критерій приймання |
|---|---|---|
| 1 | Локальна інфраструктура. PostgreSQL/PostGIS, RabbitMQ, SeaweedFS mini, Alembic та bootstrap | Повторний bootstrap успішний. Запис PostgreSQL, черги й персистентне повідомлення RabbitMQ та об’єкт у `bronze` переживають перевідтворення контейнерів |
| 2 | OLX Discovery, реєстр URL і outbox publisher | Discovery записує URL. Планувальник створює задачі та події для доступних URL. Publisher позначає подію після підтвердженої доставки в потрібну чергу |
| 3 | Listing Scraper і Bronze | Стабільний `capture_id`, один знімок за паралельних умовних PUT, відновлення після збою між записом у S3 та комітом PostgreSQL |
| 4 | Normalizer, Silver і replay | Дубль повідомлення дає одне спостереження. Старий знімок зберігається в історії. Поточний стан визначає новіший `observed_at` |
| 5 | Перша вибірка й оцінка якості | Перевірити заповнення полів, точність географії, класифікацію будинків і характеристики з кількома джерелами. На основі вибірки визначити вимоги до Analyzer |

## Локальний запуск

Потрібен Docker із Compose v2. Python 3.13 та uv запускаються в образі bootstrap.
Образ PostGIS для цієї версії доступний для amd64. На Apple Silicon він запускається через емуляцію Docker Desktop.

```bash
cp .env.example .env
docker compose up -d --wait postgres rabbitmq seaweedfs
docker compose run --build --rm bootstrap
```

Bootstrap запускає `alembic upgrade head`, оголошує довговічні черги `listing.fetch` і `bronze.ready` та їхні `.dlq`, перевіряє доступність bucket `bronze`. SeaweedFS створює bucket під час запуску через `S3_BUCKET`. Початкова міграція створює `crawl.targets`, `crawl.fetch_jobs` і `crawl.outbox`. Міграція Silver належить до кроку 4.

| Сервіс | Адреса на хості | Адреса всередині Compose |
|---|---|---|
| PostgreSQL | `127.0.0.1:5432` | `postgres:5432` |
| RabbitMQ | `127.0.0.1:5672` | `rabbitmq:5672` |
| RabbitMQ UI | [localhost:15672](http://localhost:15672) | `rabbitmq:15672` |
| SeaweedFS S3 | `http://127.0.0.1:8333` | `http://seaweedfs:8333` |

Користувач PostgreSQL і RabbitMQ — `real_estate`. Локальні паролі й S3-ключі задаються в `.env`. За конфлікту портів вкажи `POSTGRES_PORT`, `RABBITMQ_PORT`, `RABBITMQ_UI_PORT` або `S3_PORT` у `.env`.

## Перевірка інфраструктури

```bash
./infra/check-persistence.sh
```

Скрипт застосовує міграції, записує тестові дані в усі три сервіси, перевідтворює контейнери з тими самими named volumes і читає дані назад. Тимчасовий запис, чергу й об’єкт прибирає під час завершення. Запуск перериває активні з’єднання із сервісами на час перевідтворення.

Після перевірки `docker compose down` зупиняє стек і зберігає named volumes.

## OLX Discovery

Після запуску інфраструктури й bootstrap збери до трьох сторінок видачі про продаж будинків у Вінниці.

```bash
docker compose run --build --rm bootstrap real-estate-discovery --max-pages 3
```

### Структура Scrapy-проєкту

- `scrapy.cfg` вказує на `real_estate/settings.py`, де зареєстровано пакет spider-ів і налаштування проєкту.
- `real_estate/scrapy_settings.py` містить Pydantic-моделі з дефолтами. Налаштування Item Pipeline й extension для Discovery підключені через `custom_settings` цього spider-а.
- `real_estate/spiders/` містить spider-и й парсинг видачі, `real_estate/downloaders/` — HTTP-транспорт, `real_estate/pipelines/` — обробку item-ів, `real_estate/extensions/` — лічильники Discovery та підсумкові логи на сигналах Scrapy.
- `real_estate/repositories/` містить SQL та транзакції Discovery і outbox. Pipeline і publisher викликають репозиторії через їхні методи.

Discovery завантажує HTTP і HTTPS через `curl_cffi`. Scrapy керує перевіркою `robots.txt`, перенаправленнями, cookies та повторними спробами. HTTP 403 потрапляє в журнал помилок Discovery. Ліміт відповіді `DOWNLOAD_MAXSIZE` за замовчуванням становить 8 МіБ. Транспорт перериває завантаження під час читання, щойно тіло перевищує ліміт. Scrapy застосовує той самий ліміт під час розпакування.

Якщо запускаєш скрипти з хоста, `uv` встановить ті самі команди. Запусти інфраструктуру через Compose і застосуй bootstrap, скопіюй `.env.example` у `.env` та підстав актуальні значення, якщо змінював паролі або порти.

```bash
uv run --locked --env-file .env real-estate-discovery --max-pages 3
```

З кореня репозиторію доступні й стандартні команди Scrapy.

```bash
uv run --locked scrapy list
uv run --locked --env-file .env scrapy crawl olx_discovery -a max_pages=1
```

Нативна команда приймає одну видачу через `-a url=...` і попередній ідентифікатор через `-a run_id=...`. Для автоматизації використовуй `real-estate-discovery`: вона підтримує кілька `--url` і повертає ненульовий код при помилках запитів або запису.

Для додаткових населених пунктів передай `--url` для кожної видачі OLX. Якщо передано хоча б один `--url`, використовуються лише передані видачі. Параметр `--max-pages` застосовується окремо до кожної видачі. За замовчуванням використовується [видача Вінниці](https://www.olx.ua/uk/nedvizhimost/doma/prodazha-domov/vinnitsa/). Discovery збирає всі типи будинків і не визначає відстань за назвою видачі.

Discovery записує URL через Item Pipeline у `crawl.targets`. Його `run_id` ідентифікує запуск збору URL. Підсумок містить сторінки, посилання, оброблені URL, дублі в межах сторінки й помилки. Заплановані задачі рахуються окремою командою.

Publisher за замовчуванням обробляє поточний backlog. Команда `docker compose run --rm bootstrap real-estate-outbox --watch` залишає його працювати з секундним інтервалом очікування при порожній черзі. Публікація використовує стабільний `event_id`, персистентні повідомлення й підтвердження RabbitMQ. Втрата підтвердження або збій після підтвердження й до коміту може спричинити повторну доставку того самого `event_id`.

```bash
uv run --locked python -m unittest discover -s tests
```

Для інтеграційної перевірки задай `DISCOVERY_TEST_DATABASE_URL` у форматі `postgresql+psycopg://...` до окремої порожньої бази з уже застосованою міграцією. Тест створює свій набір задач і використовує тестовий обмінник RabbitMQ.

## Listing Scraper

Після bootstrap і Discovery запусти publisher і Listing Scraper worker в окремих терміналах.

```bash
docker compose run --build --rm bootstrap real-estate-outbox --watch
docker compose run --rm bootstrap real-estate-listing-scraper
```

У cron запускай команду нижче з кореня репозиторію. Вона читає URL з `crawl.targets` і в одній транзакції створює `crawl.fetch_jobs` та outbox-події `listing.fetch` лише для оголошень, які ще ніколи не мали задачі. Оголошення з попередньою задачею пропускаються незалежно від її статусу, зокрема `captured` або `failed`; повторні спроби наявної задачі зберігаються. Discovery продовжує оновлювати час останньої появи оголошень. Для повтору того самого запуску передай `--run-id` зі значенням із логу `listing_scheduled`.

```bash
docker compose run --rm bootstrap real-estate-listing-schedule
```

Publisher надсилає `listing.fetch` і `bronze.ready`. Окремий consumer забирає до 50 наявних повідомлень і передає їхні задачі одному spider `olx_target`; неповний пакет не чекає заповнення. Processor резервує задачі в PostgreSQL і продовжує lease під час обробки. Обмеження частоти запитів до OLX діє для всіх задач пакета. Безпосередньо через `scrapy crawl` цей spider не запускає worker.

Перший Target Item Pipeline формує знімок із метаданими, другий записує його в `bronze` за ключем `olx/listings/<capture_id>.json.gz`. Поле `body_base64` зберігає байти тіла HTML або JSON, а `media_urls` містить доступні посилання з метаданих Open Graph. Після завершення spider processor для кожної успішної задачі окремо змінює статус на `captured` і створює `bronze.ready` в одній транзакції; лише після цього підтверджується відповідне повідомлення. Помилки й повторні спроби обліковуються окремо для кожної задачі.

Тимчасові помилки повторюються з backoff, а повідомлення вичерпаної задачі потрапляє в `listing.fetch.dlq`. Якщо процес зупиниться після запису знімка, повторна доставка використовує той самий `capture_id` і вже збережений об’єкт. Відповіді HTTP 403, 404 і 410 мають окремі значення `outcome` у знімку.

Для кожного оголошення 20-секундний timeout обмежує сумарний час його HTTP-запитів, включно з redirect. Очікування в черзі Scrapy, обмеження частоти й запит `robots.txt` у цей час не входять.

```sql
SELECT id, status, attempts, raw_key, last_error
FROM crawl.fetch_jobs
ORDER BY created_at DESC
LIMIT 20;
```

Щоб окремо перевірити, що два паралельні умовні PUT залишають один знімок на твоєму SeaweedFS mini, виконай із запущеним Compose:

```bash
SEAWEEDFS_TEST_ENDPOINT_URL=http://127.0.0.1:8333 \
  uv run --locked --env-file .env python -m unittest discover -s tests -p test_listing_scraper.py
```

## Наступний крок

Normalizer читатиме `bronze.ready` і витягуватиме структуровані поля оголошень у Silver.
