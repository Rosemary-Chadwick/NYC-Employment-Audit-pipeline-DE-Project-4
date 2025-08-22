import os
from minio import Minio
from minio.error import S3Error
import dotenv

from src.logger import setup_logging
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd
import snowflake.connector
import io


logger = setup_logging()
dotenv.load_dotenv()

def process_csv_file(minio_client, conn, obj):
    try:
        minio_response = minio_client.get_object(
            bucket_name=os.getenv("MINIO_BUCKET_NAME"),
            object_name=obj.object_name,
        )
        data = minio_response.read().decode("utf-8") # converts bytes to strings
        logger.info(f"Read data from {obj.object_name}")
        minio_response.close()
        minio_response.release_conn()

        df = pd.read_csv(io.StringIO(data)) # wraps a string so pandas can read it
        logger.info(f"Transformed data from {obj.object_name} to DataFrame")

        # Add primary key
        df.insert(0, "id", range(1, len(df) + 1))
        logger.info(f"Added primary key to DataFrame for {obj.object_name}")

        table_name = f"{obj.object_name.split('.')[0].replace('-', '_').upper()}_BRONZE"

        write_pandas(
            conn,
            df,
            table_name=table_name,
            database=os.getenv("SNOWFLAKE_DATABASE"),
            auto_create_table=True,
            schema=os.getenv("SNOWFLAKE_SCHEMA_BRONZE"),
            overwrite=True,
        )
        logger.info(f"Successfully uploaded {obj.object_name} to Snowflake table {table_name}")
        return obj.object_name
        
    except Exception as e:
        logger.error(f"Error processing {obj.object_name}: {e}")
        return None 
    
def get_csv_files_from_minio(minio_client):
    try:
        objects_to_process = minio_client.list_objects(
            bucket_name=os.getenv("MINIO_BUCKET_NAME"), recursive=True
        )
        
        csv_files = []
        for obj in objects_to_process:
            if obj.object_name.endswith(".csv"):
                csv_files.append(obj)
                logger.info(f"Found CSV file: {obj.object_name}")
        
        return csv_files
        
    except S3Error as e:
        logger.error(f"MinIO S3Error while listing objects: {e}")
        return []


def minio_raw_data_to_snowflake():
    try:
        minio_client = Minio(
            endpoint=os.getenv("MINIO_EXTERNAL_URL"),
            access_key=os.getenv("MINIO_ACCESS_KEY"),
            secret_key=os.getenv("MINIO_SECRET_KEY"),
            secure=False,
        )
        logger.info("Connected to MinIO")

        conn = snowflake.connector.connect(
            user=os.getenv("SNOWFLAKE_USER"),
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema=os.getenv("SNOWFLAKE_SCHEMA_BRONZE"),
            role=os.getenv("SNOWFLAKE_ROLE"),
        )
        logger.info("Connected to Snowflake")

        csv_files = get_csv_files_from_minio(minio_client)
        
        if not csv_files:
            logger.info("No CSV files found to process")
            return

        successful_files = []
        failed_files = []
        
        for csv_file in csv_files:
            result = process_csv_file(minio_client, conn, csv_file)
            if result:
                successful_files.append(result)
            else:
                failed_files.append(csv_file.object_name)

        logger.info(f"Processing complete. Success: {len(successful_files)}, Failed: {len(failed_files)}")
        if failed_files:
            logger.warning(f"Failed files: {failed_files}")

    except S3Error as e:
        logger.error(f"MinIO S3Error: {e}")
    except snowflake.connector.Error as e:
        logger.error(f"Snowflake connection error: {e}")
    except Exception as e:
        logger.error(f"An unexpected error occurred: {e}")
    finally:
        # Clean up connections
        if 'conn' in locals():
            conn.close()
            logger.info("Snowflake connection closed")


if __name__ == "__main__":
    minio_raw_data_to_snowflake()