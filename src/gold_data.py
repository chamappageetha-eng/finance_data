import silver_data
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark.sql.functions import broadcast


def gold_analysis(spark,transactions_df,accounts_df,fraud_alerts_df,loans_df,broadcast_df,left_df,inner_df,left_anti_df,left_semi_df,full_df):

    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.debug.maxToStringFields","100")

    print("Gold Finance Data")

    # ==================================================
    # PERFORMANCE OPTIMIZATION
    # ==================================================

    print("AQE Enabled")

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "true"
    )

    # Early Fraud Filtering
    print("Early Fraud Filtering")

    fraud_txn_df = transactions_df.filter(
        col("fraud_flag") == 0
    )

    fraud_txn_df.show()

    # Broadcast Join Optimization
    print("Broadcast Join")

    optimized_join_df = transactions_df.join(
        broadcast(accounts_df),
        "account_id",
        "inner"
    )

    optimized_join_df.show()

    # ==================================================
    # 1. ACCOUNT TRANSACTION SUMMARY
    # ==================================================

    print("Account Transaction Summary")

    account_summary_df = transactions_df.groupBy(
        "account_id"
    ).agg(
        count("txn_id").alias("total_transactions"),
        sum("amount").alias("total_amount"),
        avg("amount").alias("avg_amount")
    )

    account_summary_df.show()

    # Merchant Spend Analysis
    print("Merchant Spend Analysis")

    merchant_spend_df = transactions_df.groupBy(
        "merchant",
        "merchant_category"
    ).agg(
        sum("amount").alias("total_spend")
    ).orderBy(
        col("total_spend").desc()
    )

    merchant_spend_df.show()

    # Monthly Fraud Trend
    print("Monthly Fraud Trend")

    monthly_fraud_df = transactions_df.filter(
        col("fraud_flag") == 0
    ).withColumn(
        "month",
        date_format(
            "txn_date",
            "yyyy-MM"
        )
    ).groupBy(
        "month"
    ).agg(
        count("txn_id")
        .alias("fraud_count")
    )

    monthly_fraud_df.show()

    # Loan NPA Analysis
    print("Loan NPA Analysis")

    npa_df = loans_df.groupBy(
        "npa_flag"
    ).agg(
        count("loan_id")
        .alias("loan_count"),
        sum("outstanding")
        .alias("total_outstanding"),
        avg("outstanding")
        .alias("avg_outstanding")
    )

    npa_df.show()

    # ==================================================
    # 2. WINDOW FUNCTIONS
    # =================================================

    # Account Ranking
    print("Account Ranking")

    rank_window = Window.partitionBy(
        "account_id"
    ).orderBy(
        col("balance").desc()
    )

    account_rank_df = accounts_df.withColumn(
        "rank",
        rank().over(rank_window)
    )

    account_rank_df.select(
        "account_id",
        "customer_name",
        "balance",
        "rank"
    ).show()

    # Running Balances
    print("Running Balances")

    running_window = (Window.partitionBy(
        "account_id"
    ).orderBy(
        'account_id'
    ).rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow)
    )

    running_balance_df = accounts_df.withColumn(
        'running_balance', sum('balance').over(running_window)
    )

    running_balance_df.select(
        "account_id",
        "balance",
        "running_balance"
    ).show()

    # Fraud Trend Analysis
    print("Fraud Trend Analysis")

    # 7-transaction fraud velocity window
    fraud_window = (Window.partitionBy(
        "account_id"
    ).orderBy("txn_date")
    .rowsBetween(-6, 0)
    )
    fraud_trend_df = (transactions_df
        .withColumn(
        "fraud_7tx", sum("fraud_flag").over(fraud_window))
        .withColumn(
        "amount_7tx", sum("amount").over(fraud_window))
    )
    fraud_trend_df.show()

    # Risk Segmentation
    print("Risk Segmentation")

    risk_window = Window.partitionBy(
        "credit_risk"
    ).orderBy(
        col("balance").desc()
    )

    risk_segment_df = accounts_df.withColumn(
        "risk_rank",
        dense_rank()
        .over(risk_window)
    )

    risk_segment_df.select(
        "account_id",
        "customer_name",
        "credit_risk",
        "balance",
        "risk_rank"
    ).show()

    print("Gold Layer Completed")