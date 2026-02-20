from pyspark.sql import DataFrame, functions as F
from meter_platform.common.models import DQRule


def run_dq(df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame]:
    """
    Applies a list of DQRules to a DataFrame and splits it into passing and failing rows.

    A row passes if and only if it satisfies all rules. A row failing any single
    rule is routed to the failed DataFrame.

    Args:
        df:    Input DataFrame to validate.
        rules: List of DQRule objects defining the validation conditions.

    Returns:
        Tuple of (passed_df, failed_df). Neither DataFrame is written here —
        callers are responsible for persisting both.

    Example:
        passed, failed = run_dq(intervals_df, interval_rules(config))
    """
    # Step 1 — evaluate all rules in one pass
    rule_cols = [
        rule.condition.alias(f"__rule_{rule.name}")
        for rule in rules
    ]
    df_with_rules = df.select("*", *rule_cols)

    # Step 2 — collect failed rule names per row
    failed_flags = [
        F.when(~F.col(f"__rule_{rule.name}"), F.lit(rule.name))
        for rule in rules
    ]
    dq_failed_rules = F.array_remove(F.array(*failed_flags), None)

    # Step 3 — annotate
    enriched_df = (
        df_with_rules
        .withColumn("dq_failed_rules", dq_failed_rules)
        .withColumn("dq_passed", F.size(dq_failed_rules) == 0)
        .drop(*[f"__rule_{rule.name}" for rule in rules])
    )

    failed_df = enriched_df.filter(~F.col("dq_passed"))

    return enriched_df, failed_df

