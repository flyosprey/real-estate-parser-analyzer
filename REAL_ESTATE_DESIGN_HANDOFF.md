# Real Estate Parser & Analyzer

Architecture, implementation status, and handoff plan for another LLM. Verified against the `real-estate-parser-analyzer` repository on November 30, 2026. The baseline is commit `d46d9de` on `feat/listing-scraper`. At the time of verification, the local branch was one commit ahead of `origin/feat/listing-scraper`. Provide the receiving agent with this document and access to a checkout containing that commit.

## Assignment for the LLM

Read this document and `README.md`, then verify the current HEAD and working tree status. Continue with **Normalizer → Silver** if it is still pending in the checkout. First implement the path from the existing `bronze.ready` event to a transactional write of a single observation. Then implement replay and verify recovery behavior. Reuse the existing contracts and infrastructure. Change URL discovery, transport, or queues only when this stage requires it.

## Goals and first-release scope

Collect OLX listings for houses for sale in Vinnytsia and nearby settlements. The personal shortlist should contain detached houses within a 30 km straight-line radius of a configurable point in Vinnytsia. Retain parts of houses, duplexes, and townhouses so Silver can filter by property type. A settlement-level location gives an approximate distance. Listings near the radius boundary require a more precise location. Driving time, original media downloads, cross-source matching of physical properties, and the Analyzer belong to later stages. Define the Analyzer's scope and decide whether to add a Gold layer after reviewing the first dataset.

The stack uses Python 3.13, uv, Scrapy, curl_cffi, lxml, RabbitMQ with aio-pika, PostgreSQL/PostGIS with SQLAlchemy Core, psycopg and Alembic, and SeaweedFS mini through the S3 API with boto3. Pydantic defines the contracts. Docker Compose runs the local environment with persistent volumes.

## Data flow

1. **Discovery** crawls OLX search result pages and writes canonical listing URLs to `crawl.targets`. The unique key is `(source, source_url_key)`. Keep the key embedded in the URL, such as `ID11c14p`, in a separate field from the numeric ID exposed on the listing page, such as `933773221`.
2. **Scheduler** runs as a separate command. It reads the registry and creates `crawl.fetch_jobs` and `listing.fetch` outbox events in one transaction. Reusing a `run_id` deduplicates jobs by `(target_id, run_id)`. A new run schedules eligible targets for new observations. Targets with active jobs are skipped.
3. **Outbox publisher** publishes events to RabbitMQ and marks them sent after confirmed publication. A failure between confirmation and the database commit can cause redelivery with the same `event_id`.
4. **Target worker** consumes `listing.fetch`. **`OlxTargetSpider` is the sole Scrapy spider for individual listing pages.** Once the raw snapshot is in Bronze, the worker sets the job to `captured`, records `raw_key`, and adds a `bronze.ready` event to the outbox in one transaction.
5. **Normalizer** will consume `bronze.ready`, load the snapshot from SeaweedFS, extract fields through an OLX adapter, and write Silver. The first release ends with a verified Silver dataset.

## Existing code map

| File | Responsibility |
|---|---|
| `real_estate/spiders/olx_discovery.py`, `real_estate/pipelines/discovery.py` | Discovery spider and persistence of the URLs found on each results page |
| `real_estate/listing_schedule.py`, `real_estate/repositories/fetch_jobs.py` | Scheduling, job claims with leases, state transitions, and the completion transaction |
| `real_estate/spiders/olx_target.py` | `OlxTargetSpider` starts the consumer, fetches listing URLs through Scrapy, validates redirects, and constructs `TargetResponse` |
| `real_estate/listing_scraper.py` | `ListingScraper` manages a fetch job. The spider passes in `self.fetch` and `self._persist`. The class handles claims, retries, and completion. The `consume` function ACKs or rejects deliveries |
| `real_estate/pipelines/target.py`, `real_estate/bronze.py` | `TargetBronzePipeline` writes a `ListingSnapshot` through `BronzeStorage` |
| `real_estate/events.py`, `real_estate/outbox.py`, `real_estate/repositories/outbox.py` | Versioned events and outbox publication |
| `infra/bootstrap.py`, `migrations/versions/0001_crawl.py`, `compose.yaml` | Queue and Bronze setup, the initial PostgreSQL schema, and local infrastructure |

Both `real-estate-listing-scraper` and `scrapy crawl olx_target` start the same `OlxTargetSpider`. Keep that single path for fetching listings. Consider renaming the job processor from `ListingScraper` to `ListingFetchJobProcessor` separately if the distinction needs to be clearer in code.

## Contracts and recovery

| Contract | Fields and behavior |
|---|---|
| `listing.fetch` | `schema_version`, `event_id`, `job_id` |
| `bronze.ready` | `schema_version`, `event_id`, `capture_id`, `source`, `raw_key` |
| Bronze | Bucket `bronze`, key `olx/listings/<capture_id>.json.gz`. Gzip-compressed JSON containing `schema_version`, `capture_id`, `run_id`, source, original and final URLs, UTC `observed_at`, HTTP status, content type, `outcome`, `body_base64`, and `media_urls`. The current implementation collects media links from Open Graph metadata |

- Fetch job states are `pending`, `running`, `retry_wait`, `captured`, and `failed`. A claim increments `attempts` atomically. State updates check the attempt number to prevent a worker with an expired lease from overwriting a newer attempt.
- The current retry loop holds the delivery open during backoff and claims the job again when `next_attempt_at` is due. A redelivery can reclaim a job after its lease expires. An advisory lock and `prefetch_count=1` enforce one OLX worker processing one job at a time. A separate retry scheduler would only be needed if the project adopts a different concurrency or delay model.
- Temporary HTTP or storage failures have a bounded retry budget. The consumer rejects invalid messages and jobs with permanent or exhausted failures without requeueing, which sends the delivery to the DLQ. It ACKs a redelivery for an already `captured` job.
- A conditional S3 PUT with `If-None-Match: *` and a stable key give each `capture_id` one snapshot object. After a failure between the PUT and the database commit, the worker verifies the existing object's metadata and completes the job using that object.
- HTTP 401/403 produces `forbidden`, 404/410 produces `not_found`, and 2xx produces `ok`. The `captured` state means the raw observation was stored. Mark a listing as taken down only when the source provides an unambiguous signal. Treat access blocks, timeouts, and disappearance from search results as separate observations.

## Implementation plan

| Stage | Status | Acceptance criteria |
|---|---|---|
| 1. Infrastructure | Present in code | Bootstrap is repeatable. Database rows, persistent RabbitMQ messages, and Bronze objects survive container recreation |
| 2. Discovery, scheduling, and outbox | Present in code | Duplicate URLs produce one target. Reusing a `run_id` creates no duplicate jobs. Events have stable IDs and confirmed publication |
| 3. Target worker and Bronze | Present in code | Concurrent conditional PUTs produce one snapshot. Processing recovers from a failure after PUT. Exhausted jobs are visible in the database and DLQ |
| 4. Normalizer and Silver | Next | An event creates one observation, duplicate deliveries create no extra rows, an older snapshot arriving late cannot replace the current state, and replay works from Bronze |
| 5. First dataset | After Silver | Assess field coverage, geographic precision, property classification, conflicting claims, and failure reasons. Use the results to define the Analyzer |

### Stage 4 implementation sequence

1. Add Bronze reads, gzip decompression, base64 decoding, and validation of the schema version and the `capture_id` and `source` shared by the event and snapshot. The OLX adapter extracts fields from the saved response bytes. Represent unknown fields as `null` and preserve the source currency.
2. Add a Silver migration. `silver.listings` has a unique `(source, external_id)`, a canonical URL, and a reference to the current observation. `silver.listing_observations` has a unique `capture_id`, `raw_key`, `observed_at`, extracted listing fields, and the normalizer version. `silver.attribute_claims` stores attributes with their provenance and evidence. `silver.listing_media` stores URLs, display order, and the observation reference. Store the precision of geographic data. If an unsuccessful HTTP response has no external ID, use existing data to link it to a known listing where possible. Otherwise record a separate processing outcome. Use actual source identifiers for listing identity.
3. Write the observation, claims, media, and current state in one transaction. Update the current state atomically by `observed_at` and define a deterministic tie-breaker for equal timestamps. ACK after commit. Use bounded retries for temporary storage or database failures. Record diagnostics and dead-letter invalid messages or unrecoverable format errors. Log `capture_id`, `event_id`, source, and the error reason. A normalization failure leaves the raw snapshot available for replay.
4. Add explicit replay by `capture_id` or `raw_key`. Replay applies a new normalizer version to the same observation, updates its derived rows transactionally, and preserves the original `observed_at`. Test redelivery after commit, two distinct captures, out-of-order delivery, replay, and a failure partway through the transaction.
5. Verify the OLX adapter with a local HTML snapshot. The reference example is a property in Pyrohovo with URL key `ID11c14p`. Its historical snapshot should yield `part_of_house`, a floor area of 58.5 m², a plot area of 430 m², a price of 43,500 USD, and two separate bathroom claims. If that snapshot is unavailable in the checkout, use or add a representative local fixture with explicit expected values.

Prioritize property type, price, floor and plot areas, rooms and floors, construction materials and year, condition and renovations, utilities, heating, access, outbuildings, local infrastructure, location, and seller type.

## Run and verify

Run these commands from the repository root. For a fresh checkout, create `.env` from `.env.example`.

```bash
docker compose up -d --wait postgres rabbitmq seaweedfs
docker compose run --build --rm bootstrap
docker compose run --rm bootstrap real-estate-discovery --max-pages 3
docker compose run --rm bootstrap real-estate-listing-schedule
uv run --locked python -m unittest discover -s tests
```

Run `docker compose run --rm bootstrap real-estate-outbox --watch` and `docker compose run --rm bootstrap scrapy crawl olx_target` in separate terminals. Inspect `crawl.fetch_jobs` and verify that `captured` jobs have matching objects in Bronze. See the README for the integration test commands and the `DISCOVERY_TEST_DATABASE_URL` and `SEAWEEDFS_TEST_ENDPOINT_URL` settings. Use `./infra/check-persistence.sh` in a test environment to check persistence.

The handoff verification ran `uv run --locked --offline python -m unittest discover -s tests`. Of the 16 tests, 12 passed and 4 were skipped. Compose and live end-to-end collection from OLX remain unverified in this session.
