from pyspark import pipelines as dp
from pyspark.sql import functions as F


def read(name):
    return spark.read.table(name)


def agg(df, keys, columns):
    return df.groupBy(*keys).agg(*[F.expr(sql).alias(name) for name, sql in columns.items()])


def count_if(condition):
    return f"sum(CASE WHEN {condition} THEN 1 ELSE 0 END)"


CHURNED = "subscriber_status = 'CHURNED'"


@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():
    df = (
        read("silver_subscribers")
        .join(read("silver_plans").select("plan_id", "plan_name", "plan_type"), "plan_id", "left")
        .fillna({"plan_name": "Unknown", "plan_type": "UNKNOWN"})
    )
    columns = {
        "total_subscribers": "count(subscriber_id)",
        "active_subscribers": count_if("subscriber_status = 'ACTIVE'"),
        "churned_subscribers": count_if(CHURNED),
    }
    reasons = {
        "price": "PRICE",
        "network": "NETWORK_QUALITY",
        "competitor": "COMPETITOR_OFFER",
        "service": "POOR_SERVICE",
        "relocation": "RELOCATION",
    }
    for short, reason in reasons.items():
        columns[f"churned_by_{short}"] = count_if(f"{CHURNED} AND churn_reason = '{reason}'")
    return agg(df, ["region", "plan_type", "plan_name"], columns).withColumn(
        "churn_rate_percentage",
        F.expr("round(churned_subscribers / total_subscribers * 100, 2)"),
    )


@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():
    df = (
        read("silver_usage")
        .join(read("silver_subscribers").select("subscriber_id", "region", "plan_id"),
              "subscriber_id", "left")
        .join(read("silver_plans").select("plan_id", "plan_type"), "plan_id", "left")
        .fillna({"region": "Unknown", "plan_type": "UNKNOWN"})
    )
    result = agg(df, ["usage_month", "region", "plan_type"], {
        "usage_subscribers": "count(DISTINCT subscriber_id)",
        "total_data_gb": "round(sum(data_used_gb), 2)",
        "total_voice_minutes": "sum(voice_minutes)",
        "total_sms": "sum(sms_count)",
        "total_dropped_calls": "sum(dropped_calls)",
        "total_revenue": "round(sum(bill_amount), 2)",
    })
    return (
        result
        .withColumn("avg_revenue_per_subscriber",
                    F.expr("round(total_revenue / usage_subscribers, 2)"))
        .withColumn("avg_data_gb_per_subscriber",
                    F.expr("round(total_data_gb / usage_subscribers, 2)"))
    )


@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():
    df = (
        read("silver_tickets")
        .join(read("silver_subscribers").select("subscriber_id", "region"),
              "subscriber_id", "left")
        .fillna({"region": "Unknown"})
        .withColumn("created_month", F.trunc("created_date", "month"))
    )
    result = agg(df, ["created_month", "region", "category"], {
        "total_tickets": "count(ticket_id)",
        "subscribers_with_tickets": "count(DISTINCT subscriber_id)",
        "resolved_tickets": count_if("ticket_status = 'RESOLVED'"),
        "open_tickets": count_if("ticket_status = 'OPEN'"),
        "escalated_tickets": count_if("ticket_status = 'ESCALATED'"),
        "high_priority_tickets": count_if("priority = 'HIGH'"),
        "total_resolution_hours": "round(sum(resolution_hours), 2)",
    })
    return result.withColumn(
        "avg_resolution_hours",
        F.expr("CASE WHEN resolved_tickets > 0 "
               "THEN round(total_resolution_hours / resolved_tickets, 2) ELSE 0 END"),
    )


@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():
    usage = agg(read("silver_usage"), ["subscriber_id"], {
        "avg_dropped_calls": "avg(dropped_calls)",
        "avg_bill": "avg(bill_amount)",
    })
    tickets = agg(read("silver_tickets"), ["subscriber_id"], {
        "ticket_count": "count(ticket_id)",
        "unresolved": count_if("ticket_status IN ('OPEN', 'ESCALATED')"),
    })
    df = (
        read("silver_subscribers")
        .join(read("silver_plans").select("plan_id", "plan_type"), "plan_id", "left")
        .join(usage, "subscriber_id", "left")
        .join(tickets, "subscriber_id", "left")
        .fillna({"plan_type": "UNKNOWN"})
        .fillna(0, subset=["ticket_count", "unresolved"])
        .withColumn("ticket_band", F.expr(
            "CASE WHEN ticket_count = 0 THEN 'NO_TICKETS' "
            "WHEN ticket_count <= 2 THEN '1_TO_2_TICKETS' "
            "ELSE '3_OR_MORE_TICKETS' END"))
        .withColumn("network_band", F.expr(
            "CASE WHEN avg_dropped_calls IS NULL THEN 'NO_USAGE' "
            "WHEN avg_dropped_calls <= 2 THEN 'GOOD' "
            "WHEN avg_dropped_calls <= 4 THEN 'FAIR' ELSE 'POOR' END"))
    )
    return agg(df, ["plan_type", "ticket_band", "network_band"], {
        "total_subscribers": "count(subscriber_id)",
        "churned_subscribers": count_if(CHURNED),
        "unresolved_tickets": "sum(unresolved)",
        "avg_monthly_bill": "round(avg(avg_bill), 2)",
    }).withColumn(
        "churn_rate_percentage",
        F.expr("round(churned_subscribers / total_subscribers * 100, 2)"),
    )
