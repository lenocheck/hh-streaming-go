import os
import pyarrow as pa
from pyspark.sql import SparkSession

CAT = "hh"
WAREHOUSE = os.environ.get("WAREHOUSE", "/work/warehouse")
CATALOG_DB = os.environ.get("CATALOG_DB", "/work/warehouse/catalog.db")
WAREHOUSE_URI = os.environ.get("WAREHOUSE_URI", "file://" + WAREHOUSE)

def get_spark(app="hh-hw6"):
    return (SparkSession.builder.appName(app).master("local[*]")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.sql.shuffle.partitions", "12")
            .getOrCreate())


def get_pyiceberg():
    from pyiceberg.catalog.sql import SqlCatalog
    props = {"uri": "sqlite:///" + CATALOG_DB, "warehouse": WAREHOUSE_URI}
    if os.environ.get("S3_ENDPOINT"):
        props.update({"s3.endpoint": os.environ["S3_ENDPOINT"], "s3.access-key-id": os.environ["S3_KEY"], "s3.secret-access-key": os.environ["S3_SECRET"], "s3.region": "us-east-1"})
    return SqlCatalog(CAT, **props)


def _norm_type(t):
    if pa.types.is_large_string(t):
        return pa.string()
    if pa.types.is_large_list(t) or pa.types.is_list(t):
        return pa.list_(_norm_type(t.value_type))
    return t


def to_spark(spark, table):
    table = table.cast(pa.schema([pa.field(f.name, _norm_type(f.type), f.nullable) for f in table.schema]))
    try:
        return spark.createDataFrame(table)
    except Exception as e:
        print("createDataFrame(Arrow) не сработал (%s: %s), используем pandas" % (type(e).__name__, e))
        return spark.createDataFrame(table.to_pandas())


def to_arrow(df):
    return df.toArrow()


def create_or_replace(cat, ident, table, partition=None, properties=None):
    props = {"write.format.default": "parquet", "write.parquet.compression-codec": "zstd"}
    if properties:
        props.update(properties)
    if cat.table_exists(ident):
        try:
            cat.purge_table(ident)
        except Exception:
            if cat.table_exists(ident):
                cat.drop_table(ident)
    t = cat.create_table(ident, schema=table.schema, properties=props)
    if partition:
        col, transform, name = partition
        with t.update_spec() as u:
            u.add_field(col, transform, name)
    t.append(table)
    return t