"""Contrast a single UNION checkpoint with independently named regional flows."""

from functools import reduce

from pyspark import pipelines as dp

schema = spark.conf.get("demo.schema")
regions = spark.conf.get("demo.regions").split(",")
COLUMNS = ["order_id", "region", "amount", "ordered_at"]


@dp.table(name="orders_union", comment="Regional orders sharing one UNION checkpoint")
def orders_union():
    """Combine configured regions in one stream whose source count can change."""
    # Adding a source changes the UNION topology, unlike adding an independent flow.
    sources = [spark.readStream.table(f"{schema}.orders_{region}").select(*COLUMNS) for region in regions]
    return reduce(lambda left, right: left.unionByName(right), sources)


# Keeping this ledger outside pipeline ownership exposes full-refresh redelivery.
dp.create_sink("union_feed_sink", "delta", {"tableName": f"{schema}.partner_feed_union"})


@dp.append_flow(target="union_feed_sink", name="to_partner_feed_union")
def to_partner_feed_union():
    """Deliver the UNION stream to its own existing partner ledger."""
    return spark.readStream.table("orders_union")
