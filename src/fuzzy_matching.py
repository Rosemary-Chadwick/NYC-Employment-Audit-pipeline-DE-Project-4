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


def calculate_fuzzy_match(jobs_df, payroll_df, threshold=85):
    # Create payroll strings
    payroll_df['comparison_string'] = (
        payroll_df['AGENCY_NAME'].astype(str) + ' ' + 
        payroll_df['TITLE_DESCRIPTION'].astype(str)
    ).str.strip()
    
    payroll_strings = payroll_df['comparison_string'].unique()
    match_results = []
    
    for index, job_row in jobs_df.iterrows():
        business_title = str(job_row['BUSINESS_TITLE']).strip()
        if not business_title or business_title == 'nan':
            continue
        
        for payroll_string in payroll_strings:
            try:
                score = rapidfuzz_fuzz.token_set_ratio(business_title, payroll_string)
            except:
                score = fuzzywuzzy_fuzz.token_set_ratio(business_title, payroll_string)
                if score >= threshold:
                    payroll_data = payroll_df[
                        payroll_df['comparison_string'] == payroll_string
                    ].iloc[0]

                # Check if payroll salary falls within range
                payroll_salary = payroll_data['BASE_SALARY_ANNUAL']
                job_salary_from = job_row['SALARY_RANGE_FROM']
                job_salary_to = job_row['SALARY_RANGE_TO']
                
                if (payroll_salary >= job_salary_from and payroll_salary <= job_salary_to):
                    match_results.append({
                        'job_id': job_row['id'],
                        'job_business_title': business_title,
                        'job_agency': job_row['AGENCY'],
                        'job_salary_range_from': job_row['SALARY_RANGE_FROM'],
                        'job_salary_range_to': job_row['SALARY_RANGE_TO'],
                        'job_posting_duration': job_row['POSTING_DURATION'],
                        'match_score': score,
                        'matched_comparison_string': payroll_string,
                        'payroll_agency_name': payroll_data['AGENCY_NAME'],
                        'payroll_title_description': payroll_data['TITLE_DESCRIPTION'],
                        'payroll_base_salary_annual': payroll_data['BASE_SALARY_ANNUAL'],
                    })
    
    results_df = pd.DataFrame(match_results)
    if len(results_df) > 0:
        results_df.insert(0, 'id', range(1, len(results_df) + 1))
    
    logger.info(f"Found {len(results_df)} matches above {threshold}% threshold")
    return results_df


def main(threshold=85):
    logger.info("Starting fuzzy matching...")
    
    conn = get_snowflake_connection()
    
    jobs_df = pd.read_sql("""
        SELECT "id", "job_id", AGENCY, BUSINESS_TITLE, SALARY_RANGE_FROM, SALARY_RANGE_TO, POSTING_DURATION
        FROM NYC_PROJECT4_DB.SILVER.STG_NYC_JOBS
    """, conn)
    
    payroll_df = pd.read_sql("""
        SELECT "id", AGENCY_NAME, TITLE_DESCRIPTION, BASE_SALARY_ANNUAL
        FROM NYC_PROJECT4_DB.SILVER.STG_NYC_PAYROLL
    """, conn)
    
    results_df = calculate_fuzzy_match(jobs_df, payroll_df, threshold)
    
    if len(results_df) > 0:
        write_pandas(
            conn,
            results_df,
            table_name="NYC_JOBS_PAYROLL_FUZZY_MATCHES",
            database=os.getenv("SNOWFLAKE_DATABASE"),
            schema="GOLD",
            auto_create_table=True,
            overwrite=True,
        )
        logger.info(f"Wrote {len(results_df)} results to Gold layer")
    
    conn.close()
    return results_df


if __name__ == "__main__":
    main(threshold=85)