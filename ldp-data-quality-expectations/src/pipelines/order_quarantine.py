from pyspark import pipelines as dp
from pyspark.sql.functions import expr

RULES = {"has_customer": "customer_id IS NOT NULL", "positive_amount": "amount > 0"}
combined_rules = " AND ".join(f"({condition})" for condition in RULES.values())
quarantine_flag = f"NOT coalesce(({combined_rules}), false)"
failure_names = ", ".join(
    f"CASE WHEN NOT coalesce(({condition}), false) THEN '{name}' END"
    for name, condition in RULES.items()
)


@dp.table(private=True, comment="Orders annotated with NULL-safe routing and failed rule names")
@dp.expect_all(RULES)
def orders_checked():
    """Evaluate one shared rules dictionary without losing NULL-valued comparisons."""
    return (
        spark.readStream.table("raw_orders")
        .withColumn("is_quarantined", expr(quarantine_flag))
        .withColumn("failed_rules", expr(
            f"filter(array({failure_names}), rule_name -> rule_name IS NOT NULL)"
        ))
    )


@dp.table(comment="Valid orders available for revenue reporting")
def orders_valid():
    """Publish only rows passing every rule."""
    return spark.readStream.table("orders_checked").filter("is_quarantined = false").drop(
        "is_quarantined", "failed_rules"
    )


@dp.table(comment="Invalid orders retained with the names of all failed rules")
def orders_quarantine():
    """Preserve invalid rows and their repair reasons."""
    return spark.readStream.table("orders_checked").filter("is_quarantined = true").drop(
        "is_quarantined"
    )
