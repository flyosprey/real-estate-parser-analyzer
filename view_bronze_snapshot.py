import argparse
import gzip
from contextlib import closing
from os import environ

from infra.connections import bronze_client


def main() -> None:
    parser = argparse.ArgumentParser(description="Print a Bronze snapshot as JSON.")
    parser.add_argument("key", help="S3 object key from fetch_jobs.raw_key")
    args = parser.parse_args()

    with closing(bronze_client()) as client:
        obj = client.get_object(Bucket=environ["S3_BUCKET"], Key=args.key)
        with closing(obj["Body"]) as body:
            print(gzip.decompress(body.read()).decode("utf-8"))


if __name__ == "__main__":
    main()
