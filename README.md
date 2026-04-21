📊 Bank Statement Data Pipeline (Python + MySQL)




🚀 Overview:-
This project is a data pipeline that processes bank statements (CSV & PDF), cleans and transforms the data, and stores it into a structured MySQL database using a Medallion Architecture (Bronze → Silver → Gold).
It helps convert raw banking data into meaningful insights automatically.



🧱 Architecture:-
🥉 Bronze Layer (Raw Data)
Stores raw transaction data as JSON
No transformation applied
Source tracking included
🥈 Silver Layer (Clean Data)
Data cleaning and standardization
Handles:
Date formatting
Column normalization
Transaction classification (DEBIT / CREDIT)
Invalid data handling
🥇 Gold Layer (Analytics)
Aggregated insights like:
Total Debit
Total Credit
Average Balance
Total Transactions




📂 Project Structure:- 
├── Record-of-banking-statement-pipeline/
│   ├── 01-2018-30-2018-banking-statment-dataset.csv
│   ├── bank_statement.pdf
│
├── proj1.py
├── bank_satement_clean.csv
└── README.md



⚙️ Technologies Used:-
Python 🐍
MySQL 🗄️
Pandas
pdfplumber
JSON
Regex

🛠️ Setup Instructions:-
1️⃣ Install Dependencies
pip install pandas pdfplumber mysql-connector-python
2️⃣ Setup MySQL
Make sure MySQL is running and update credentials in code:
conn = mysql.connector.connect(
    host="localhost",
    user="root",
    password="12345678"
)
3️⃣ Run the Pipeline
python proj1.py

🔄 How It Works
Step 1: Extract
Reads CSV & PDF files

Step 2: Load to Bronze
Raw data stored in: 
bronze_transactions

Step 3: Transform (Silver)
Cleans and standardizes data
Stored in:
silver_transactions

Step 4: Aggregate (Gold)
Generates summary:
gold_summary




🧠 Key Features:-
Supports both CSV & PDF inputs
Automatic schema handling
Data validation (is_valid)
Transaction type detection
End-to-end pipeline automation


🗄️ Database Schema:-
Bronze Table
bronze_transactions(
    id,
    raw_data,
    source_file,
    ingestion_time
)
Silver Table
silver_transactions(
    id,
    date,
    description,
    debit,
    credit,
    balance,
    transaction_type,
    source_file,
    is_valid
)
Gold Table
gold_summary(
    id,
    total_debit,
    total_credit,
    avg_balance,
    total_transactions,
    generated_at
)
📈 Sample Output
Cleaned dataset: bank_satement_clean.csv
Aggregated insights stored in database
