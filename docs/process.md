**Starting point: the business problem**

Before writing a line of code you need to answer one question — what does the business actually need? In this case it would have been something like:

> "We receive smart meter readings from multiple meters. We need to store them reliably, know when data is bad, and make them available for downstream analysis."

That single sentence contains the core requirements if you pull it apart:
- *multiple meters* → data arrives in batches, probably nested/hierarchical
- *reliably* → idempotent writes, no silent failures, rerunnable
- *know when data is bad* → data quality checks with visibility into what failed
- *downstream analysis* → structured, queryable storage

---

**Arriving at the architecture**

From those requirements you'd work through a few decisions in order:

*Where does data land first?* Raw files in cloud storage — you never transform in place, you always preserve the original. That gives you a recovery point if processing goes wrong.

*How do you structure storage?* The medallion pattern (bronze/silver/gold) emerges naturally here. Bronze is "raw but structured" — you've parsed the JSON and written it to Delta but applied minimal transformation. Silver is cleaned and conformed. Gold is aggregated for reporting. You don't design all three upfront, you start with bronze and let the others emerge from actual downstream needs.

*How do you handle nested data?* Meter readings arrive with meters containing intervals and registers. You can't query nested structs easily so you explode them into flat tables — one row per interval, one row per register. That's how `explode_intervals` and `explode_registers` came from.

*How do you handle bad data?* You have two options — reject it or quarantine it. Rejection loses data permanently. Quarantine preserves the row, routes it to a separate table, and lets you fix and reprocess later. Quarantine is almost always the right answer for a data platform.

*How do you make it rerunnable?* Every run gets a `run_id`, every row gets ingestion metadata stamped on it, writes use `append` with `mergeSchema`. That means you can rerun a failed job and reason about which rows came from which run.

*How do you separate concerns?* Reader handles ingestion, transformations handle shaping, DQ handles validation, writer handles persistence. Each is independently testable. The pipeline is just orchestration.

---

**The process that produces this structure**

1. Sketch the data flow on paper first — source → raw → flatten → validate → write. Don't touch code yet.
2. Understand the source schema deeply. What does a raw meter reading actually look like? Where is it nested? What fields are mandatory?
3. Write the transformation logic first with small sample DataFrames. Get the shape right before worrying about the pipeline around it.
4. Add DQ rules based on what the business considers valid data — these should come from domain knowledge, not guesswork.
5. Wire it together in the pipeline only once the pieces work independently.
6. Add config last — start with hardcoded values, then extract anything that varies by environment.

---

**Next logical steps to expand**

*Silver layer* — this is the natural next step. Bronze is raw and flat. Silver applies business logic: standardise timestamps to UTC, normalise UoMs to a single unit, deduplicate readings, resolve meter IDs against a reference table. The same pattern applies — reader, transformations, DQ rules, writer, pipeline.

*Incremental processing* — right now you're reading everything in the volume on every run. As data grows you need to track watermarks — "last processed file" or "last processed timestamp" — and only process new arrivals. Delta Lake's `readStream` or a simple watermark table handles this.

*Schema evolution* — source systems change their JSON structure without warning. You need a strategy: reject unknown fields, pass them through, or alert on schema drift. `mergeSchema` handles additive changes but not breaking ones.

*Data lineage* — as you add silver and gold layers you'll want to trace a gold aggregate back to the raw file it came from. `run_id` gives you that at the bronze level but you need to carry it forward through silver and gold writes.

*Monitoring* — the DQ counts you're logging are a start but they should be written somewhere queryable. A `dq_metrics` table with one row per rule per run lets you track data quality trends over time and alert when failure rates spike.

*Testing* — unit tests for each transformation using small hardcoded DataFrames, integration tests that run the full pipeline against a fixture volume in a dev catalog. This is where the separation of concerns pays off — you can test `explode_intervals` completely independently of the pipeline.

*Orchestration* — once you have bronze and silver, you need silver to run after bronze completes. That's where Databricks job dependencies or a proper orchestrator like Airflow or Databricks Workflows DAGs come in.

---

The honest answer to "where do I start" is always the same: start with the data. Understand its shape, its quality, its volume, and its arrival pattern before making any architectural decisions. Everything else follows from that.



**Start with the problem statement**

You have a DataFrame of interval readings. Some rows will be bad — missing meter IDs, negative consumption values, unrecognised units. You need to separate good rows from bad ones before writing to Delta. That's it. Everything else is just how you implement that cleanly.

---

**First attempt: inline filtering**

The most naive solution is just filter directly in the pipeline:

```python
intervals_df = intervals_df.filter(
    F.col("meter_id").isNotNull() &
    F.col("consumption_value") >= 0
)
```

This works but has immediate problems. Bad rows are silently dropped — you have no record of what failed or why. The rules are buried in the pipeline, mixed in with orchestration logic. If you want the same rule on registers you copy-paste it. There's no way to report on DQ over time.

---

**Second attempt: capture failures**

You realise you need to keep the bad rows, not drop them:

```python
pass_condition = (
    F.col("meter_id").isNotNull() &
    F.col("consumption_value") >= 0
)

passed = intervals_df.filter(pass_condition)
failed = intervals_df.filter(~pass_condition)
```

Better — now you can write `failed` somewhere. But the rules are still hardcoded inline, still not reusable, and you still don't know *which* rule a failing row broke.

---

**Third attempt: name the rules**

You want to know why a row failed. So you start thinking of each check as a named thing:

```python
rules = {
    "not_null_meter_id": F.col("meter_id").isNotNull(),
    "positive_consumption": F.col("consumption_value") >= 0,
}
```

Now you can iterate over them, apply each one, and tag the row with which rule it broke. A dict gets you there but it's not very expressive — it's just a mapping, it carries no behaviour and can't be extended later.

---

**Fourth attempt: model a rule as an object**

A dict entry has a name and a condition. That's a natural candidate for a dataclass:

```python
@dataclass
class DQRule:
    name: str
    condition: Column
```

Now a rule is a first-class thing. You can pass lists of them around, inspect them, extend them later with severity levels or metadata. This is the `DQRule` you have now — it's the simplest possible object that captures the concept.

---

**Fifth attempt: extract the runner**

Now that rules are objects you can write a function that takes any DataFrame and any list of rules and applies the same split logic. The function doesn't need to know anything about intervals or registers — it just needs rules and a DataFrame:

```python
def run_dq(df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame]:
    pass_condition = reduce(lambda a, b: a & b, [rule.condition for rule in rules])
    passed = df.filter(pass_condition)
    failed = df.filter(~pass_condition)
    return passed, failed
```

This is `run_dq`. It's generic. You can call it with interval rules or register rules or silver rules — it doesn't care. The logic lives once.

---

**Sixth attempt: separate rule definitions per domain**

You now have a generic runner but you need to define the actual rules for intervals and registers. These belong together by domain, not scattered across the pipeline. So you create `dq_rules.py` and define two functions that return lists of `DQRule` objects:

```python
def interval_rules(config: dict) -> list[DQRule]:
    valid_uoms = config["dq"]["valid_uoms"]
    return [
        DQRule("not_null_meter_id",    F.col("meter_id").isNotNull()),
        DQRule("positive_consumption", F.col("consumption_value") >= 0),
        DQRule("valid_uom",            F.col("uom").isin(valid_uoms))
    ]
```

They take `config` so that anything that varies by environment — like `valid_uoms` — comes from outside rather than being hardcoded. The rules themselves are pure declarations. No Spark actions, no side effects.

---

**What the design decisions bought you**

Each step solved a specific problem:

| Problem | Solution |
|---|---|
| Bad rows silently dropped | Split into passed/failed |
| Don't know which rule failed | Named rules |
| Logic scattered in pipeline | Rules as objects, extracted to own module |
| Duplicated logic across tables | Generic `run_dq` runner |
| Hardcoded valid values | Config-driven rule parameters |

---

**Where it naturally goes next**

The current implementation tells you a row failed but not which specific rule it broke. If `meter_id` is null and `consumption_value` is negative, it just lands in `failed`. For debugging at scale that's not enough — you want a `failed_rule` column on the quarantine table.

That means extending `run_dq` to tag rows:

```python
def run_dq(df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame]:
    # add a column for each rule: True/False
    for rule in rules:
        df = df.withColumn(rule.name, rule.condition)

    rule_cols = [rule.name for rule in rules]
    pass_condition = reduce(lambda a, b: a & b, [F.col(c) for c in rule_cols])

    passed = df.filter(pass_condition).drop(*rule_cols)
    failed = df.filter(~pass_condition)  # keep the rule columns so you know why
    return passed, failed
```

Now every row in `intervals_failed` has boolean columns showing exactly which rules it broke. That's the next natural evolution — and it requires no changes to `DQRule`, no changes to `dq_rules.py`, just a change to the runner. That's the payoff of the design: each piece has one responsibility and changes are localised.