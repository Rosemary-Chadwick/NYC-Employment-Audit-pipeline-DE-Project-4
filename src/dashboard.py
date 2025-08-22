import streamlit as st
import pandas as pd
import plotly.express as px
import snowflake.connector
import numpy as np
import os
import warnings
from dotenv import load_dotenv

# Page config
st.set_page_config(
    page_title="NYC Hiring Audit Dashboard",
    page_icon="🏛️",
    layout="wide"
)

warnings.filterwarnings('ignore')
load_dotenv()

@st.cache_data
def load_data():
    conn = snowflake.connector.connect(
        user=os.getenv('SNOWFLAKE_USER'),
        password=os.getenv('SNOWFLAKE_PASSWORD'),
        account=os.getenv('SNOWFLAKE_ACCOUNT'),
        warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
        database=os.getenv('SNOWFLAKE_DATABASE'),
        schema=os.getenv('SNOWFLAKE_SCHEMA_GOLD'),
        role=os.getenv('SNOWFLAKE_ROLE')
    )
    
    cursor = conn.cursor()
    
    # Load payroll fuzzy matches
    cursor.execute("SELECT * FROM NYC_PROJECT4_DB.GOLD.NYC_JOBS_PAYROLL_FUZZY_MATCHES")
    columns1 = [desc[0] for desc in cursor.description]
    data1 = cursor.fetchall()
    payroll_df = pd.DataFrame(data1, columns=columns1)
    
    # Load lightcast fuzzy matches
    cursor.execute("SELECT * FROM NYC_PROJECT4_DB.GOLD.NYC_JOBS_LIGHTCAST_FUZZY_MATCHES")
    columns2 = [desc[0] for desc in cursor.description]
    data2 = cursor.fetchall()
    lightcast_df = pd.DataFrame(data2, columns=columns2)
    
    cursor.close()
    conn.close()
    return payroll_df, lightcast_df

st.title("🏛️ NYC Hiring Audit Dashboard")

payroll_df, lightcast_df = load_data()

# Key metrics
col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Total Jobs", len(payroll_df))
with col2:
    st.metric("Avg Duration", f"{payroll_df['job_posting_duration'].mean():.0f} days")
with col3:
    st.metric("Perfect Matches", f"{(payroll_df['match_score'] == 100).sum()}")

# Duration analysis (pie chart)
payroll_df['duration_cat'] = pd.cut(payroll_df['job_posting_duration'], 
                           bins=[0, 30, 90, 180, 600], 
                           labels=['≤30 days', '31-90 days', '91-180 days', '>180 days'])

fig = px.pie(values=payroll_df['duration_cat'].value_counts().values,
             names=payroll_df['duration_cat'].value_counts().index,
             title="Job Posting Duration")
st.plotly_chart(fig)

# Data Tables
st.subheader("📊 Job Matching Analysis")

# Payroll table (full width)
st.write("**🏛️ NYC Jobs → Payroll Matches**")
payroll_display = payroll_df[['job_business_title', 'matched_comparison_string', 'match_score', 'job_salary_range_from', 'job_salary_range_to']].copy()
payroll_display.columns = ['Job Title', 'Matched String', 'Match %', 'Min Salary', 'Max Salary']
st.dataframe(payroll_display, use_container_width=True, height=400)

st.divider()

# Lightcast table (full width)
st.write("**🔍 NYC Jobs → Lightcast Market Matches**")
lightcast_display = lightcast_df[['job_business_title', 'lightcast_job_title', 'lightcast_match_score']].copy()
lightcast_display['lightcast_match_score'] = lightcast_display['lightcast_match_score'].round(0)
lightcast_display.columns = ['Job Title', 'Lightcast Match', 'Match %']
st.dataframe(lightcast_display, use_container_width=True, height=300)