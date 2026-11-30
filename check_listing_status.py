from sqlalchemy import create_engine, text

from infra.connections import database_url


def main() -> None:
    engine = create_engine(database_url())
    try:
        with engine.connect() as connection:
            rows = connection.execute(text("""
                SELECT id, status, attempts, raw_key, last_error
                FROM crawl.fetch_jobs ORDER BY created_at DESC LIMIT 20
            """))
            for row in rows:
                print(row)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
