"""Fan regional streams and immutable history slices into orders, then a partner sink."""

from pyspark import pipelines as dp
from pyspark.sql.functions import col

schema = spark.conf.get("demo.schema")
regions = spark.conf.get("demo.regions").split(",")
batches = [batch for batch in spark.conf.get("demo.backfill_batches").split(",") if batch]
prefix = spark.conf.get("demo.flow_prefix")
COLUMNS = ["order_id", "region", "amount", "ordered_at"]

dp.create_streaming_table(
    "orders",
    comment="Regional orders plus one-time history slices",
    table_properties={"pipelines.reset.allowed": spark.conf.get("demo.allow_reset")},
)


def add_region(region):
    """Bind one region per flow so new regions leave existing checkpoints intact."""
    # Flow names must stay stable because they identify streaming checkpoints.
    @dp.append_flow(target="orders", name=f"{prefix}_{region}")
    def flow():
        """Read only this bound region's append-only stream."""
        return spark.readStream.table(f"{schema}.orders_{region}").select(*COLUMNS)


def add_backfill(batch):
    """Bind an immutable history slice to a distinct one-time flow name."""
    # ONCE needs a batch read and runs again when a full refresh rebuilds the target.
    @dp.append_flow(target="orders", name=f"backfill_{batch}", once=True)
    def flow():
        """Append this history batch without continuously scanning for late rows."""
        return spark.read.table(f"{schema}.orders_history").where(col("batch") == batch).select(*COLUMNS)


for region in regions:
    add_region(region)
for batch in batches:
    add_backfill(batch)

# The partner owns this target; full refresh must not be mistaken for clearing it.
dp.create_sink("partner_feed_sink", "delta", {"tableName": f"{schema}.partner_feed"})


@dp.append_flow(target="partner_feed_sink", name="to_partner_feed")
def to_partner_feed():
    """Deliver every appended order to the existing partner ledger."""
    return spark.readStream.table("orders")
