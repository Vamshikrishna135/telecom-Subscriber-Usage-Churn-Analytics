from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def silver(source, key, transforms, rules):
    @dp.materialized_view(name=f"silver_{source}_validated")
    def validated():
        df = spark.read.table(f"bronze_{source}")
        for column, expression in transforms.items():
            df = df.withColumn(column, F.expr(expression))
        df = df.withColumn("duplicate_count", F.count("*").over(Window.partitionBy(key)))
        reasons = [
            F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(code))
            for code, rule in rules.items()
        ]
        reasons.append(F.when(F.col("duplicate_count") > 1, F.lit(f"DUPLICATE_{key.upper()}")))
        return (
            df.withColumn("validation_reason", F.concat_ws("; ", *reasons))
            .withColumn("record_status",
                        F.when(F.col("validation_reason") == "", "VALID").otherwise("REJECTED"))
        )

    @dp.materialized_view(name=f"silver_{source}")
    def valid():
        return (
            spark.read.table(f"silver_{source}_validated")
            .filter("record_status = 'VALID'")
            .drop("record_status", "validation_reason", "duplicate_count")
        )

    @dp.materialized_view(name=f"silver_{source}_rejected")
    def rejected():
        return (
            spark.read.table(f"silver_{source}_validated")
            .filter("record_status = 'REJECTED'")
            .withColumn("rejected_timestamp", F.current_timestamp())
        )


def trim(*columns):
    return {c: f"trim({c})" for c in columns}


def upper(*columns):
    return {c: f"upper(trim({c}))" for c in columns}


def title(*columns):
    return {c: f"initcap(trim({c}))" for c in columns}


def number(data_type, *columns):
    return {c: f"try_cast({c} AS {data_type})" for c in columns}


def date(*columns):
    return {c: f"cast(try_to_timestamp({c}, 'yyyy-MM-dd') AS date)" for c in columns}


silver(
    "plans", "plan_id",
    {**trim("plan_id"), **title("plan_name"), **upper("plan_type"),
     **number("double", "monthly_fee", "data_limit_gb"),
     **number("int", "voice_limit_minutes", "contract_months")},
    {"MISSING_PLAN_ID": "plan_id != ''",
     "MISSING_PLAN_NAME": "plan_name != ''",
     "INVALID_PLAN_TYPE": "plan_type IN ('PREPAID', 'POSTPAID')",
     "INVALID_MONTHLY_FEE": "monthly_fee > 0",
     "INVALID_DATA_LIMIT": "data_limit_gb > 0",
     "INVALID_VOICE_LIMIT": "voice_limit_minutes >= 0",
     "INVALID_CONTRACT_MONTHS": "contract_months >= 0"},
)

silver(
    "subscribers", "subscriber_id",
    {**trim("subscriber_id", "plan_id"), **title("subscriber_name", "region"),
     **upper("gender", "subscriber_status", "churn_reason"),
     **date("activation_date", "churn_date")},
    {"MISSING_SUBSCRIBER_ID": "subscriber_id != ''",
     "MISSING_SUBSCRIBER_NAME": "subscriber_name != ''",
     "INVALID_GENDER": "gender IN ('MALE', 'FEMALE', 'OTHER')",
     "MISSING_REGION": "region != ''",
     "MISSING_PLAN_ID": "plan_id != ''",
     "INVALID_ACTIVATION_DATE": "activation_date <= current_date()",
     "INVALID_SUBSCRIBER_STATUS": "subscriber_status IN ('ACTIVE', 'CHURNED')",
     "CHURN_STATUS_MISMATCH":
         "(subscriber_status = 'CHURNED' AND churn_date IS NOT NULL "
         "AND churn_date >= activation_date) "
         "OR (subscriber_status = 'ACTIVE' AND churn_date IS NULL)",
     "INVALID_CHURN_REASON":
         "churn_reason IS NULL OR churn_reason IN ('PRICE', 'NETWORK_QUALITY', "
         "'COMPETITOR_OFFER', 'POOR_SERVICE', 'RELOCATION')"},
)

silver(
    "usage", "usage_id",
    {**trim("usage_id", "subscriber_id"), **date("usage_month"),
     **number("double", "data_used_gb", "bill_amount"),
     **number("int", "voice_minutes", "sms_count", "dropped_calls")},
    {"MISSING_USAGE_ID": "usage_id != ''",
     "MISSING_SUBSCRIBER_ID": "subscriber_id != ''",
     "INVALID_USAGE_MONTH": "usage_month IS NOT NULL",
     "INVALID_DATA_USED": "data_used_gb >= 0",
     "INVALID_VOICE_MINUTES": "voice_minutes >= 0",
     "INVALID_SMS_COUNT": "sms_count >= 0",
     "INVALID_DROPPED_CALLS": "dropped_calls >= 0",
     "INVALID_BILL_AMOUNT": "bill_amount >= 0"},
)

silver(
    "tickets", "ticket_id",
    {**trim("ticket_id", "subscriber_id"),
     **upper("category", "priority", "ticket_status"),
     **date("created_date"), **number("double", "resolution_hours")},
    {"MISSING_TICKET_ID": "ticket_id != ''",
     "MISSING_SUBSCRIBER_ID": "subscriber_id != ''",
     "INVALID_CREATED_DATE": "created_date <= current_date()",
     "INVALID_CATEGORY":
         "category IN ('BILLING', 'NETWORK', 'DEVICE', 'PLAN_CHANGE', 'OTHER')",
     "INVALID_PRIORITY": "priority IN ('LOW', 'MEDIUM', 'HIGH')",
     "INVALID_TICKET_STATUS": "ticket_status IN ('OPEN', 'RESOLVED', 'ESCALATED')",
     "TICKET_STATUS_MISMATCH":
         "(ticket_status = 'RESOLVED' AND resolution_hours IS NOT NULL "
         "AND resolution_hours >= 0) "
         "OR (ticket_status IN ('OPEN', 'ESCALATED') AND resolution_hours IS NULL)"},
)
