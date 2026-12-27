"""The bench's pipelines by layer: what lands in bronze and silver, and which services
carry it there. `make diagram` renders docs/images/architecture.png (needs Graphviz's
`dot`); the pre-commit hook runs it whenever this file changes.

    uv run --group docs python docs/diagrams/architecture.py
"""

from pathlib import Path

from diagrams import Cluster, Diagram, Edge
from diagrams.aws.analytics import (
    Athena,
    Glue,
    GlueDataCatalog,
    KinesisDataFirehose,
    KinesisDataStreams,
)
from diagrams.aws.compute import Lambda
from diagrams.aws.database import DatabaseMigrationService, RDSPostgresqlInstance
from diagrams.aws.storage import SimpleStorageServiceS3, SimpleStorageServiceS3Bucket

OUT = Path(__file__).resolve().parents[1] / "images" / "architecture"

# One colour per pipeline, on every edge it owns.
STREAM = "#1f6feb"  # dms_stream
BATCH = "#d97706"  # dms_batch
STREAMING_TABLE = "#16a34a"  # dms_stream_st


def flow(color: str, label: str = "", style: str = "solid") -> Edge:
    return Edge(color=color, label=label, fontcolor=color, style=style, penwidth="2")


def transform() -> Edge:
    # Not part of the data path's ranking, so the Lambda sits beside its Firehose.
    return Edge(
        color=STREAM, style="dashed", label="transform", fontcolor=STREAM, constraint="false"
    )


graph_attr = {
    "fontsize": "22",
    "pad": "0.4",
    "nodesep": "0.5",
    "ranksep": "1.0",
    "splines": "spline",
}

# Fixed node ids keep the layout the same from one render to the next.
with Diagram(
    "cdc-iceberg-bench: bronze and silver",
    filename=str(OUT),
    outformat="png",
    show=False,
    direction="LR",
    graph_attr=graph_attr,
):
    with Cluster("Source (source-app)"):
        rds = RDSPostgresqlInstance("RDS for PostgreSQL 17\nschema demo", nodeid="rds")

    with Cluster("Capture: one DMS replication instance"):
        dms_stream = DatabaseMigrationService("DMS task\ndms-stream", nodeid="dms_stream")
        dms_batch = DatabaseMigrationService("DMS task\ndms-batch", nodeid="dms_batch")
        kinesis = KinesisDataStreams("Kinesis Data Streams\non-demand, KMS", nodeid="kinesis")

    with Cluster("Bronze: every change, append-only"):
        with Cluster("dms_stream"):
            fh_bronze = KinesisDataFirehose("Firehose\nbronze", nodeid="fh_bronze")
            fn_bronze = Lambda("transform\n(bronze)", nodeid="fn_bronze")
            bronze_stream = SimpleStorageServiceS3Bucket(
                "Iceberg\ndms_stream_bronze.*", nodeid="bronze_stream"
            )
        with Cluster("dms_stream_st"):
            bronze_st = SimpleStorageServiceS3(
                "S3 Tables (Iceberg)\ndms_stream_st.changes", nodeid="bronze_st"
            )
        with Cluster("dms_batch"):
            bronze_batch = SimpleStorageServiceS3Bucket(
                "Parquet files\ndms_batch_bronze.*", nodeid="bronze_batch"
            )

    with Cluster("Silver: current state, time travel"):
        with Cluster("dms_stream"):
            fh_silver = KinesisDataFirehose("Firehose\nsilver (upsert)", nodeid="fh_silver")
            fn_silver = Lambda("transform\n(silver)", nodeid="fn_silver")
            silver_stream = SimpleStorageServiceS3Bucket(
                "Iceberg\ndms_stream_silver.*", nodeid="silver_stream"
            )
        with Cluster("dms_batch"):
            merge = Glue("Glue job\nMERGE every 4 h", nodeid="merge")
            silver_batch = SimpleStorageServiceS3Bucket(
                "Iceberg\ndms_batch_silver.*", nodeid="silver_batch"
            )

    with Cluster("Query"):
        catalog = GlueDataCatalog("Glue Data Catalog\n+ s3tablescatalog", nodeid="catalog")
        athena = Athena("Athena\nworkgroup cdc-iceberg-bench", nodeid="athena")

    # Capture
    rds >> flow(STREAM, "logical replication") >> dms_stream
    rds >> flow(BATCH, "logical replication") >> dms_batch
    dms_stream >> flow(STREAM) >> kinesis

    # dms_stream: two Firehose streams read the same Kinesis stream
    kinesis >> flow(STREAM) >> fh_bronze
    fn_bronze >> transform() >> fh_bronze
    fh_bronze >> flow(STREAM) >> bronze_stream
    kinesis >> flow(STREAM) >> fh_silver
    fn_silver >> transform() >> fh_silver
    fh_silver >> flow(STREAM) >> silver_stream

    # dms_stream_st: a streaming table on that same stream, no Firehose or Lambda
    kinesis >> flow(STREAMING_TABLE, "streaming table") >> bronze_st

    # dms_batch: Parquet files, merged on a schedule
    dms_batch >> flow(BATCH) >> bronze_batch
    bronze_batch >> flow(BATCH) >> merge >> flow(BATCH) >> silver_batch

    # Everything is queried through the Glue catalog
    for table in (bronze_stream, bronze_st, bronze_batch, silver_stream, silver_batch):
        table >> Edge(color="#6b7280", style="dotted") >> catalog
    catalog >> Edge(color="#6b7280") >> athena
