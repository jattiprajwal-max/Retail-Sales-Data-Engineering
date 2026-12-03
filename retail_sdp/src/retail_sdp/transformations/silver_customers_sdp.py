from pyspark import pipelines as dp


# CHAPTER 4 — Auto CDC: the declarative MERGE (successor to chapter 1's
# hand-written MERGE). Two top-level calls, in this order:

# 1) The TARGET must exist first: an empty streaming table the CDC flow maintains.
#    SCD Type 2 = full history: every change closes the old row (__END_AT) and
#    opens a new version (__START_AT) — "current state" is WHERE __END_AT IS NULL.
dp.create_streaming_table(
    name="silver_customers_sdp",
    comment="Silver customers dimension: Auto CDC SCD Type 2 — one open version per customer, full change history via __START_AT / __END_AT",
)

# 2) The FLOW: keys identify the customer (identity is GIVEN here, not constructed
#    like the keyless sales feed). sequence_by = changed_at orders events by when
#    the change HAPPENED, not when we saw it — a late-arriving old event must not
#    win. op='D' rows apply as deletes; op itself is not a dimension column.
#    Incremental by construction: each update touches only new events — no planner
#    verdict, no COMPLETE_RECOMPUTE, ever.
dp.create_auto_cdc_flow(
    target="silver_customers_sdp",
    source="bronze_customers_sdp",
    keys=["customer_id"],
    sequence_by="changed_at",
    stored_as_scd_type=2,
    apply_as_deletes="op = 'D'",
    except_column_list=["op"],
)
