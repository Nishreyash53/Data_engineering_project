import pdfplumber
import pandas as pd
import os
import mysql.connector
import json
import re
from datetime import datetime


#_______File________#
input_folder = "Record-of-banking-statement-pipeline"

#________DB_SETUP_________#
conn = mysql.connector.connect(
    host = "localhost",
    user = "root",
    password = "12345678"
    # database = "name"
)
cursor = conn.cursor()
cursor.execute("CREATE DATABASE IF NOT EXISTS bank_pipeline")

cursor.execute("USE bank_pipeline")
conn.database = "bank_pipeline"

#_________CREATE TABLE_________#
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
    
#__________extract_csv__________#
def extract_csv(filepath):
    try:
        df = pd.read_csv(filepath)
        print(f"{filepath} read successfully")
        df["source_file"] = filepath
        return df
    except Exception as e:
        print(e)
        return None
    
#_________EXTRACT PDF___________#
def extract_pdf(filepath):
    all_data = []

    with pdfplumber.open(filepath) as pdf:
        for page in pdf.pages:
            table = page.extract_table()
            if table:
                df = pd.DataFrame(table[1:], columns=table[0])
                df['source_file'] = filepath
                all_data.append(df)

    if all_data:
        return pd.concat(all_data, ignore_index=True)
    return pd.DataFrame()
#______________LOAD BRAONZE______________#
def load_bronze(df,filepath):
    query = """
    INSERT INTO bronze_transactions (raw_data, source_file)
    VALUES (%s, %s)
    """

    data = [
        (json.dumps(row.to_dict()), filepath)
        for _, row in df.iterrows()
    ]

    cursor.executemany(query, data)
    conn.commit()
    
#_________________Clean for silver__________________#
def clean_for_silver(df):
    df.columns = [col.strip().lower() for col in df.columns]
    
    
    column_map = {
        'txn date': 'date',
        'date': 'date',
        'description': 'description',
        'narration': 'description', 
        'details': 'description',   
        'remarks': 'description',    
        'debit': 'debit',
        'withdrawal amt': 'debit',
        'credit': 'credit',
        'deposit amt': 'credit',
        'balance': 'balance',
        'closing balance': 'balance'
    }
    df.rename(columns=column_map, inplace=True)
    required = ['date', 'description', 'debit', 'credit', 'balance', 'source_file']
    df = df[[col for col in required if col in df.columns]]
    df['date'] = pd.to_datetime(df['date'], format='%d %b', errors='coerce')
    if 'description' not in df.columns:
        df['description'] = 'UNKNOWN'
    df["description"] = df["description"].astype(str)
    df["description"] = df["description"].apply(lambda x: re.sub(r'[^a-zA-Z0-9 ]', '', x).strip())
    
    
    for col in ["debit","credit","balance"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col],errors="coerce")
    df['transaction_type'] = df.apply(
        lambda row: "DEBIT" if pd.notnull(row.get('debit')) else "CREDIT",
        axis=1
    )
    df['is_valid'] = df['date'].notnull()

    return df


#_______________Silver_Layer_____________#
def silver_layer(df_clean):
    query = """
    INSERT INTO silver_transactions 
    (date, description, debit, credit, balance, transaction_type, source_file, is_valid)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """

    data = [
        (
            None if pd.isna(row.get('date')) else row.get('date').strftime('%Y-%m-%d'),
            row.get('description'),
            row.get('debit'),
            row.get('credit'),
            row.get('balance'),
            row.get('transaction_type'),
            row.get('source_file'),
            row.get('is_valid')
        )
        for _, row in df_clean.iterrows()
    ]
    cursor.executemany(query, data)
    conn.commit()
        


    
#___________Process file____________#
def processfile(filepath):
    try:
        print(f"file {filepath} is processing")
        if filepath.endswith(".csv"):
            df = extract_csv(filepath)
        elif filepath.endswith(".pdf"):
            df = extract_pdf(filepath)
        else:
            return
        
        if df is None or df.empty:
            print("ALERT EMPTY FILE")
            return
        load_bronze(df,filepath)
        
        
        df_clean = clean_for_silver(df)
        silver_layer(df_clean)
        df_clean.to_csv("bank_satement_clean.csv",index = False)
    except Exception as e:
        print(e)
 
#____________Generate Gold______________#
def generategold():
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
            


#________run_pipeline__________#

def run_pipeline():
    create_table()

    print(os.listdir(input_folder))

    for file in os.listdir(input_folder):
        if (file.endswith(".csv") and "clean" not in file) or file.endswith(".pdf"):
            filepath = os.path.join(input_folder, file)
            processfile(filepath)

    generategold()
    print("pipeline processed")

    
    

#________START__________#
if __name__ == "__main__":
    run_pipeline()
