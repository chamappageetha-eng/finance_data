import os
os.environ.pop("SPARK_HOME", None)
os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jre1.8.0_331"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col, rand, expr
import bronze_data
import silver_data
import gold_data

spark = SparkSession.builder \
    .appName("BroadcastJoinExample") \
    .config("spark.jars.packages", "org.apache.spark:spark-avro_2.12:3.5.6") \
    .getOrCreate()

def main():
    transactions_df, accounts_df, fraud_alerts_df, loans_df =bronze_data.bronze_analysis(spark)
    transactions_df,accounts_df,fraud_alerts_df,loans_df,broadcast_df,left_df,inner_df,left_anti_df,left_semi_df,full_df = silver_data.silver_analysis(spark, transactions_df, accounts_df, fraud_alerts_df, loans_df)
    gold_data.gold_analysis(spark,transactions_df,accounts_df,fraud_alerts_df,loans_df,broadcast_df,left_df,inner_df,left_anti_df,left_semi_df,full_df)

if __name__ == "__main__":
    print("project started")
    main()