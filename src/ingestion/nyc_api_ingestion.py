import io
import pandas as pd
from src.logger import setup_logging
import requests
import sys
import os
from minio import Minio
from dotenv import load_dotenv

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, "..", ".."))
sys.path.insert(0, parent_path)

logger = setup_logging()

load_dotenv()

minio_access_key = os.getenv("MINIO_ACCESS_KEY")
minio_secret_key = os.getenv("MINIO_SECRET_KEY")
minio_url = os.getenv("MINIO_EXTERNAL_URL")
minio_bucket_name = os.getenv("MINIO_BUCKET_NAME")
page_size = 1000


def upload_to_minio(minio_client, bucket_name, data, object_name):
    csv_buffer = io.StringIO()
    data.to_csv(csv_buffer, index=False)
    csv_bytes = csv_buffer.getvalue().encode("utf-8")
    minio_client.put_object(
        bucket_name,
        object_name,
        io.BytesIO(csv_bytes),
        length=len(csv_bytes),
        content_type="text/csv",
    )


def get_time_series_data(url):
    data = []
    offset = 0
    limit = page_size

    while True:
        params = {
            "$limit": limit,
            "$offset": offset
        }

        logger.info(
            f"Requesting data from URL: {url} with offset {offset}, limit {limit}")
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
        except requests.RequestException as e:
            logger.error(f"Request failed: {e}")
            raise e

        response_data = response.json()

        if not response_data:
            logger.info("No more data available from API")
            break

        logger.info(f"Fetched {len(response_data)} records.")
        data.extend(response_data)
        offset += len(response_data)

        if len(response_data) < limit:
            logger.info("Reached end of available data")
            break

    logger.info(f"Total records fetched: {len(data)}")
    data = pd.DataFrame(data)
    return data


def main():
    minio_client = Minio(
        minio_url,
        access_key=minio_access_key,
        secret_key=minio_secret_key,
        secure=False,
    )

    logger.info("Processing NYC Jobs API")
    jobs_url = os.getenv("NYC_JOBS_API_URL")
    jobs_data = get_time_series_data(jobs_url)
    if not jobs_data.empty:
        upload_to_minio(minio_client, minio_bucket_name,
                        jobs_data, "nyc-jobs.csv")

    logger.info("Processing NYC Payroll API")
    payroll_url = os.getenv("NYC_PAYROLL_API_URL")
    payroll_data = get_time_series_data(payroll_url)
    
    if not payroll_data.empty:
        # Filter to only 2024 and 2025 fiscal_year
        if "fiscal_year" in payroll_data.columns:
            payroll_data = payroll_data[payroll_data["fiscal_year"].isin([
                                                                         2024, 2025])]
        upload_to_minio(minio_client, minio_bucket_name,
                        payroll_data, "nyc-payroll.csv")

    logger.info("NYC APIs ingestion completed")


if __name__ == "__main__":
    main()
