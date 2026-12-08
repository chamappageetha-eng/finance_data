from pyspark.sql.functions import col
def bronze_analysis(spark):
    print("--- Bronze Analysis ---")
    transactions_df = spark.read.csv(r"C:\Users\HP\PycharmProjects\financial\data\transactions.csv", header=True)
    accounts_df = spark.read.format("json").load(r"C:\Users\HP\PycharmProjects\financial\data\accounts.json",
                                                multiline=False)
    fraud_alerts_df = spark.read.format("json").load(r"C:\Users\HP\PycharmProjects\financial\data\fraud_alerts.json",
                                                multiline=False)
    loans_df = spark.read.format("avro").load(r"C:\Users\HP\PycharmProjects\financial\data\loans.avro")

    print("--- Displaying Transactions ---")
    transactions_df.show()
    transactions_df.printSchema()

    print("--- Displaying Accounts ---")
    accounts_df.show()
    accounts_df.printSchema()

    print("--- Displaying Fraud Alerts ---")
    fraud_alerts_df.show()
    fraud_alerts_df.printSchema()

    print("--- Displaying Loans ---")
    loans_df.show()
    loans_df.printSchema()

    print("Bronze layer completed.")

    return transactions_df, accounts_df, fraud_alerts_df, loans_df