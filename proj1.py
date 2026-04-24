import pdfplumber
import pandas as pd
import os
import mysql.connector
import json
import re
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
input_folder = BASE_DIR

conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="12345678"
)

cursor = conn.cursor()
cursor.execute("CREATE DATABASE IF NOT EXISTS bank_pipeline")
cursor.execute("USE bank_pipeline")
conn.database = "bank_pipeline"


def create_table():
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS bronze_transactions (
        id INT AUTO_INCREMENT PRIMARY KEY,
        raw_data TEXT,
        source_file VARCHAR(255),
        ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS silver_transactions (
        id INT AUTO_INCREMENT PRIMARY KEY,
        date DATE,
        description TEXT,
        debit FLOAT,
        credit FLOAT,
        balance FLOAT,
        transaction_type VARCHAR(10),
        source_file VARCHAR(255),
        is_valid BOOLEAN
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS gold_summary (
        id INT AUTO_INCREMENT PRIMARY KEY,
        total_debit FLOAT,
        total_credit FLOAT,
        avg_balance FLOAT,
        total_transactions INT,
        generated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )
    """)

    conn.commit()


def extract_csv(filepath):
    try:
        df = pd.read_csv(filepath)
        df["source_file"] = filepath
        print(f"{filepath} read successfully")
        return df
    except Exception as e:
        print("CSV Error:", e)
        return None


def extract_pdf(filepath):
    all_data = []
    with pdfplumber.open(filepath) as pdf:
        for page in pdf.pages:
            table = page.extract_table()
            if table:
                df = pd.DataFrame(table[1:], columns=table[0])
                df["source_file"] = filepath
                all_data.append(df)

    return pd.concat(all_data, ignore_index=True) if all_data else pd.DataFrame()


def load_bronze(df, filepath):
    query = """
    INSERT INTO bronze_transactions (raw_data, source_file)
    VALUES (%s, %s)
    """

    data = [(json.dumps(row.to_dict()), filepath) for _, row in df.iterrows()]
    cursor.executemany(query, data)
    conn.commit()


def clean_for_silver(df):
    df.columns = [col.strip().lower() for col in df.columns]
    print("DEBUG columns:", df.columns)

    df = df.rename(columns={
        'date': 'date',
        'category': 'description',
        'debit amount': 'debit',
        'credit amount': 'credit',
        'closing balance': 'balance'
    })

    for col in ['date', 'description', 'debit', 'credit', 'balance']:
        if col not in df.columns:
            df[col] = None

    df['date'] = pd.to_datetime(df['date'], errors='coerce')

    df['description'] = df['description'].fillna('UNKNOWN')
    df['description'] = df['description'].apply(
        lambda x: re.sub(r'[^a-zA-Z0-9 ]', '', str(x)).strip()
    )

    df['debit'] = pd.to_numeric(df['debit'], errors='coerce')
    df['credit'] = pd.to_numeric(df['credit'], errors='coerce')
    df['balance'] = pd.to_numeric(df['balance'], errors='coerce')

    if 'type' in df.columns:
        df['transaction_type'] = df['type'].fillna('UNKNOWN').astype(str).str.upper()
    else:
        df['transaction_type'] = df.apply(
            lambda row: "DEBIT" if pd.notnull(row['debit']) and row['debit'] > 0 else "CREDIT",
            axis=1
        )

    df['is_valid'] = df['date'].notnull()

    df = df[['date', 'description', 'debit', 'credit', 'balance',
             'transaction_type', 'source_file', 'is_valid']]

    print("DEBUG cleaned rows:", len(df))
    print(df.head())

    return df


def silver_layer(df_clean):
    query = """
    INSERT INTO silver_transactions 
    (date, description, debit, credit, balance, transaction_type, source_file, is_valid)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """

    data = []

    for _, row in df_clean.iterrows():
        data.append((
            None if pd.isna(row['date']) else row['date'].strftime('%Y-%m-%d'),
            str(row['description']) if row['description'] is not None else "UNKNOWN",
            None if pd.isna(row['debit']) else float(row['debit']),
            None if pd.isna(row['credit']) else float(row['credit']),
            None if pd.isna(row['balance']) else float(row['balance']),
            str(row['transaction_type']) if row['transaction_type'] is not None else "UNKNOWN",
            str(row['source_file']),
            bool(row['is_valid'])
        ))

    print("DEBUG sample row:", data[0])

    cursor.executemany(query, data)
    conn.commit()


def generate_gold():
    cursor.execute("DELETE FROM gold_summary")

    query = """
    INSERT INTO gold_summary (total_debit, total_credit, avg_balance, total_transactions)
    SELECT 
        SUM(debit),
        SUM(credit),
        AVG(balance),
        COUNT(*)
    FROM silver_transactions
    WHERE is_valid = TRUE
    """

    cursor.execute(query)
    conn.commit()


def processfile(filepath):
    print(f"Processing: {filepath}")

    if filepath.endswith(".csv"):
        df = extract_csv(filepath)
    elif filepath.endswith(".pdf"):
        df = extract_pdf(filepath)
    else:
        return

    if df is None or df.empty:
        print("Empty file")
        return

    load_bronze(df, filepath)

    df_clean = clean_for_silver(df)
    df_clean = df_clean.where(pd.notnull(df_clean), None)

    if df_clean.empty:
        print("No valid data after cleaning")
        return

    silver_layer(df_clean)


def run_pipeline():
    create_table()

    cursor.execute("TRUNCATE TABLE bronze_transactions")
    cursor.execute("TRUNCATE TABLE silver_transactions")
    cursor.execute("TRUNCATE TABLE gold_summary")

    print("Files:", os.listdir(input_folder))

    for file in os.listdir(input_folder):
        if (file.endswith(".csv") and "clean" not in file) or file.endswith(".pdf"):
            filepath = os.path.join(input_folder, file)
            processfile(filepath)

    generate_gold()
    print("Pipeline completed successfully")


if __name__ == "__main__":
    run_pipeline()