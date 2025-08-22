import pandas as pd
import sys
import os
from minio import Minio
from dotenv import load_dotenv
import io

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, "..", ".."))
sys.path.append(parent_path)
from src.logger import setup_logging

logger = setup_logging()

load_dotenv()

minio_access_key = os.getenv("MINIO_ACCESS_KEY")
minio_secret_key = os.getenv("MINIO_SECRET_KEY")
minio_url = os.getenv("MINIO_EXTERNAL_URL")
minio_bucket_name = os.getenv("MINIO_BUCKET_NAME")
sample_size = 50000


def upload_to_minio(minio_client, bucket_name, data, object_name):
    csv_buffer = io.StringIO() # text stream to read and write from
    data.to_csv(csv_buffer, index=False)
    csv_bytes = csv_buffer.getvalue().encode("utf-8")
    minio_client.put_object(
        bucket_name,
        object_name,
        io.BytesIO(csv_bytes), #binary stream
        length=len(csv_bytes),
        content_type="text/csv",
    )


def get_executive_summary_data(file_path, sheet_name="Job Postings Job Titles"):
    logger.info(f"Reading Excel file: {file_path}, Sheet: {sheet_name}")
    
    try:
        # Read specific sheet
        data = pd.read_excel(file_path, sheet_name=sheet_name)
        logger.info(f"Sheet '{sheet_name}' loaded. Total shape: {data.shape}")
        
        # # Take sample for development
        # if len(data) > sample_size:
        #     data = data.head(sample_size)
        #     logger.info(f"Taking sample of {sample_size} rows from total dataset")
        
        logger.info(f"Final data shape: {data.shape}")
        logger.info(f"Columns: {list(data.columns)}")
        
        logger.info(f"First 3 rows preview:")
        logger.info(f"{data.head(3).to_string()}")
        
        return data
        
    except Exception as e:
        logger.error(f"Error reading Excel sheet '{sheet_name}': {e}")
        logger.info("Available sheets:")
        xl_file = pd.ExcelFile(file_path)
        for sheet in xl_file.sheet_names:
            logger.info(f"  - {sheet}")
        raise e


def main():
    file_path = "/opt/airflow/data/Job Posting Analytics New York NY.xls"
    
    if not os.path.exists(file_path):
        logger.error(f"Excel file not found at: {file_path}")
        return
    
    sheet_name = "Job Postings Job Titles"  
    
    data = get_executive_summary_data(file_path, sheet_name)
    
    minio_client = Minio(
        minio_url,
        access_key=minio_access_key,
        secret_key=minio_secret_key,
        secure=False,
    )
    
    # Create bucket if it doesn't exist
    if not minio_client.bucket_exists(minio_bucket_name):
        minio_client.make_bucket(minio_bucket_name)
        logger.info(f"Created bucket: {minio_bucket_name}")
    
    upload_to_minio(minio_client, minio_bucket_name, data, "lightcast-job-postings-job-titles.csv")
    logger.info(f"Job Postings Job Titles ingestion completed: {len(data)} rows")


if __name__ == "__main__":
    main()