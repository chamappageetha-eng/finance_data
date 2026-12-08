import bronze_data
from pyspark.sql.functions import *
from pyspark.sql.types import StringType
from pyspark.sql.functions import broadcast, udf


def silver_analysis(spark, transactions_df, accounts_df, fraud_alerts_df, loans_df):
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.debug.maxToStringFields","100")

    print("Silver Finance Data")

    # ==================================================
    # TRANSACTIONS OPERATIONS
    # ==================================================

    print("Amount Band Classification")

    transactions_df = transactions_df.withColumn(
        "amount_band",
        when(col("amount") < 500, "Low")
        .when(col("amount") < 50000, "Medium")
        .otherwise("High")
    )

    transactions_df.select(
        "txn_id",
        "amount",
        "amount_band"
    ).show()

    print("International Transaction Flag")

    transactions_df = transactions_df.withColumn(
        "international_flag",
        when(col("currency") != "INR", "Yes")
        .otherwise("No")
    )

    transactions_df.select(
        "txn_id",
        "currency",
        "international_flag"
    ).show()

    print("Night Transaction Flag")

    transactions_df = transactions_df.withColumn(
        "txn_date",
        to_timestamp("txn_date")
    )

    transactions_df = transactions_df.withColumn(
        "night_transaction_flag",
        when(hour(col("txn_date")).between(0, 5), "Yes")
        .otherwise("No")
    )

    transactions_df.select(
        "txn_id",
        "txn_date",
        "night_transaction_flag"
    ).show()

    # ==================================================
    # ACCOUNTS OPERATIONS
    # ==================================================

    print("Credit Risk UDF")

    def credit_risk(balance, account_type):
        if balance is None: return 'UNKNOWN'
        if account_type == 'Savings' and balance < 1000:
            return 'HIGH'
        elif account_type == 'Current' and balance < 5000:
            return 'MEDIUM'
        else:
            return 'LOW'

    risk_udf = udf(
        credit_risk,
        StringType()
    )

    accounts_df = accounts_df.withColumn(
        "credit_risk",
        risk_udf(col("account_type"), col("balance"))
    )

    accounts_df.select(
        "account_id",
        "account_type",
        "balance",
        "credit_risk"
    ).show()

    print("Account Age Calculation")

    accounts_df = accounts_df.withColumn(
        "opening_date",
        to_date("opening_date")
    )

    accounts_df = accounts_df.withColumn(
        "account_age_days",
        datediff(
            current_date(),
            col("opening_date")
        )
    )

    accounts_df.select(
        "account_id",
        "opening_date",
        "account_age_days"
    ).show()

    print("Balance Band Classification")

    accounts_df = accounts_df.withColumn(
        "balance_band",
        when(col("balance") < 1000, "Low")
        .when(col("balance") < 5000, "Medium")
        .otherwise("High")
    )

    accounts_df.select(
        "account_id",
        "balance",
        "balance_band"
    ).show()

    # ==================================================
    # LOANS OPERATIONS
    # ==================================================

    print("Repayment Percentage")

    loans_df = loans_df.withColumn(
        "repayment_percentage",
        (
            (
                col("principal")
                - col("outstanding")
            ) / col("principal")
        ) * 100
    )

    loans_df.select(
        "loan_id",
        "principal",
        "outstanding",
        "repayment_percentage"
    ).show()

    # ==================================================
    # FRAUD ALERTS OPERATIONS
    # ==================================================

    print("Timestamp Standardization")

    fraud_alerts_df = fraud_alerts_df.withColumn(
        "flagged_at",
        to_timestamp("flagged_at")
    )

    fraud_alerts_df.select(
        "alert_id",
        "flagged_at"
    ).show()

    # ==================================================
    # JOIN OPERATIONS
    # ==================================================

    print("Broadcast Join")

    broadcast_df = transactions_df.join(
        broadcast(accounts_df),
        transactions_df.account_id
        == accounts_df.account_id,
        "inner"
    ).drop(accounts_df.account_id)

    broadcast_df.select(
        "txn_id",
        "customer_name",
        "amount"
    ).show()

    print("Left Join")

    left_df = accounts_df.join(
        loans_df,
        accounts_df.account_id
        == loans_df.account_id,
        "left"
    ).drop(loans_df.account_id)

    left_df.select(
        "customer_name",
        "loan_type",
        "principal"
    ).show()

    print("Inner Join")

    inner_df = fraud_alerts_df.join(
        transactions_df,
        fraud_alerts_df.txn_id
        == transactions_df.txn_id,
        "inner"
    ).drop(transactions_df.txn_id)

    inner_df.select(
        "alert_type",
        "txn_type",
        "amount"
    ).show()

    print("Left_Anti")

    left_anti_df = transactions_df.join(
        fraud_alerts_df,
        transactions_df.txn_id
        == fraud_alerts_df.txn_id,
        "left_anti"
    )

    left_anti_df.show()

    print("Left_Semi")

    left_semi_df = transactions_df.join(
        fraud_alerts_df,
        transactions_df.txn_id
        == fraud_alerts_df.txn_id,
        "left_semi"
    )

    left_semi_df.show()

    print("Full Join")

    full_df = transactions_df.join(
        accounts_df,
        transactions_df.account_id
        == accounts_df.account_id,
        "full"
    )

    full_df.select(
        "txn_id",
        "customer_name",
        "amount",
        "balance"
    ).show()

    print("Duplicates")

    print(transactions_df.count())

    print(
        transactions_df.dropDuplicates(
            ["account_id"]
        ).count()
    )

    transactions_df.dropDuplicates(
        ["account_id"]
    ).show()

    print("Silver layer completed.")

    # ==========================================
    # RETURN DATAFRAMES
    # ==========================================

    return (
        transactions_df,
        accounts_df,
        fraud_alerts_df,
        loans_df,
        broadcast_df,
        left_df,
        inner_df,
        left_anti_df,
        left_semi_df,
        full_df
    )