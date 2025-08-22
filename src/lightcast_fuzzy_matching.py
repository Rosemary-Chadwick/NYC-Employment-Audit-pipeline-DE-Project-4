import os
import sys
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from rapidfuzz import fuzz as rapidfuzz_fuzz
from fuzzywuzzy import fuzz as fuzzywuzzy_fuzz
from dotenv import load_dotenv

current_path = os.path.dirname(os.path.abspath(__file__))
parent_path = os.path.abspath(os.path.join(current_path, ".."))
sys.path.append(parent_path)
from src.logger import setup_logging

logger = setup_logging()
load_dotenv()


def get_snowflake_connection():
    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        role=os.getenv("SNOWFLAKE_ROLE"),
    )


def calculate_lightcast_fuzzy_match(gold_df, lightcast_df, threshold=75):
    lightcast_job_titles = lightcast_df['JOB_TITLE'].unique()
    match_results = []

    for index, gold_row in gold_df.iterrows():
        job_business_title = str(gold_row['job_business_title']).strip()
        matched_comparison_string = str(gold_row['matched_comparison_string']).strip()
        
        if (not job_business_title or job_business_title == 'nan') and \
           (not matched_comparison_string or matched_comparison_string == 'nan'):
            continue
        
        best_score = 0
        best_match = None
        best_lightcast_data = None
        matched_field = None
        
        for lightcast_title in lightcast_job_titles:
            if job_business_title and job_business_title != 'nan':
                try:
                    score1 = rapidfuzz_fuzz.token_set_ratio(job_business_title, lightcast_title)
                except:
                    score1 = fuzzywuzzy_fuzz.token_set_ratio(job_business_title, lightcast_title)
                
                if score1 > best_score:
                    best_score = score1
                    best_match = lightcast_title
                    matched_field = 'job_business_title'
                    best_lightcast_data = lightcast_df[
                        lightcast_df['JOB_TITLE'] == lightcast_title
                    ].iloc[0]
            
            if matched_comparison_string and matched_comparison_string != 'nan':
                try:
                    score2 = rapidfuzz_fuzz.token_set_ratio(matched_comparison_string, lightcast_title)
                except:
                    score2 = fuzzywuzzy_fuzz.token_set_ratio(matched_comparison_string, lightcast_title)
                
                if score2 > best_score:
                    best_score = score2
                    best_match = lightcast_title
                    matched_field = 'matched_comparison_string'
                    best_lightcast_data = lightcast_df[
                        lightcast_df['JOB_TITLE'] == lightcast_title
                    ].iloc[0]
        
        if best_score >= threshold:
            match_results.append({
                'gold_record_id': gold_row['id'],
                'job_business_title': gold_row['job_business_title'],
                'matched_comparison_string': gold_row['matched_comparison_string'],
                'lightcast_match_score': best_score,
                'lightcast_matched_field': matched_field,
                'lightcast_job_title': best_match,
                'lightcast_total_postings': best_lightcast_data['TOTAL_POSTINGS'],
                'lightcast_unique_postings': best_lightcast_data['UNIQUE_POSTINGS'],
                'lightcast_median_duration': best_lightcast_data['MEDIAN_POSTING_DURATION'],
            })
    
    results_df = pd.DataFrame(match_results)
    if len(results_df) > 0:
        results_df.insert(0, 'id', range(1, len(results_df) + 1))
    
    logger.info(f"Found {len(results_df)} Lightcast matches above {threshold}% threshold")
    return results_df


def main(threshold=20):
    logger.info("Starting Lightcast fuzzy matching...")
    
    conn = get_snowflake_connection()
    
    # Load only the columns needed for matching
    gold_df = pd.read_sql("""
        SELECT "id", "job_business_title", "matched_comparison_string"
        FROM NYC_PROJECT4_DB.GOLD.NYC_JOBS_PAYROLL_FUZZY_MATCHES
    """, conn)
    
    # Load Lightcast data
    lightcast_df = pd.read_sql("""
        SELECT "id", JOB_TITLE, TOTAL_POSTINGS, 
               UNIQUE_POSTINGS, MEDIAN_POSTING_DURATION
        FROM NYC_PROJECT4_DB.SILVER.STG_LIGHTCAST
    """, conn)
    
    results_df = calculate_lightcast_fuzzy_match(gold_df, lightcast_df, threshold)
    
    if len(results_df) > 0:
        write_pandas(
            conn,
            results_df,
            table_name="NYC_JOBS_LIGHTCAST_FUZZY_MATCHES",
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema="GOLD",
            auto_create_table=True,
            overwrite=True,
        )
        logger.info(f"Wrote {len(results_df)} Lightcast matches to Gold layer")
    
    conn.close()
    return results_df


if __name__ == "__main__":
    main(threshold=20)