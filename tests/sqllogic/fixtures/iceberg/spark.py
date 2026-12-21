"""Create Spark tables in the REST namespace of one Iceberg recovery test."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[4]
TABLES = ROOT / "tests" / "resources" / "duckdb_iceberg" / "data" / "spark"


def run_in_image(output):
    image = subprocess.check_output(
        [sys.executable, ROOT / "scripts/ci/ci.py", "image"], text=True
    ).strip()
    script = Path(__file__).resolve()
    entry = Path("/serenedb") / script.relative_to(ROOT)
    uid, gid = os.getuid(), os.getgid()
    with tempfile.TemporaryDirectory() as work:
        passwd = Path(work) / "passwd"
        passwd.write_text(f"spark:x:{uid}:{gid}::/tmp:/bin/sh\n")
        args = ["docker", "run", "--rm", "--init", "--network=host", "--user", f"{uid}:{gid}",
                "-v", f"{passwd}:/etc/passwd:ro", "-v", f"{TABLES}:/serenedb/{TABLES.relative_to(ROOT)}:ro",
                "-v", f"{script}:{entry}:ro",
                "-e", "HOME=/tmp"]
        if output:
            args.extend(["-v", f"{output}:{output}"])
        if owner := os.getenv("SDB_DOCKER_OWNER"):
            args.extend(["--label", f"serenedb.owner={owner}"])
        for var in ("ICEBERG_REST_URL", "MINIO_HOST", "MINIO_PORT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY"):
            args.extend(["-e", var])
        subprocess.run([*args, image, "python3", entry, *sys.argv[1:]], check=True)


def prepare_input(spark, namespace, table):
    if table == "bucket_partitioned_uuid":
        context = spark.sparkContext
        iceberg = context._jvm.org.apache.iceberg
        types = iceberg.types.Types
        fields = context._gateway.new_array(types.NestedField, 2)
        fields[0] = types.NestedField.required(1, "id", types.IntegerType.get())
        fields[1] = types.NestedField.optional(2, "val", types.UUIDType.get())
        schema = iceberg.Schema(fields)
        spec = iceberg.PartitionSpec.builderFor(schema).bucket("val", 32).build()
        catalog = spark._jsparkSession.sessionState().catalogManager().catalog("fixture").icebergCatalog()
        identifier = iceberg.catalog.TableIdentifier.parse(f"{namespace}.{table}")
        props = context._jvm.java.util.HashMap()
        props.put("format-version", "2")
        catalog.createTable(identifier, schema, spec, props)
        return
    if table == "variant_column":
        spark.range(100).createOrReplaceTempView("parquet_file_view")
        return
    if table.startswith("pyspark_iceberg_table_"):
        source, scale = (TABLES / "typed_lineitem.sql").read_text().strip(), "0.001"
    elif table == "simple_v3_table":
        source, scale = "FROM customer", "1"
    elif table.startswith("lineitem_"):
        source = "FROM lineitem"
        scale = "1" if table == "lineitem_sf1_deletes" else "0.01"
    else:
        return
    data = Path.cwd() / f"tpch-{scale}-{'customer' if table == 'simple_v3_table' else 'lineitem'}.parquet"
    if not data.exists():
        sql = f"""
            SET extension_directory='{os.environ["SLT_DUCKDB_EXTENSIONS"]}';
            SET threads=2;
            SET memory_limit='2GB';
            CALL dbgen(sf={scale});
            COPY ({source}) TO '{data}' (FORMAT PARQUET);
        """
        subprocess.run(["duckdb", "-batch", "-bail", ":memory:"], input=sql, text=True, check=True)
    spark.read.parquet(str(data)).createOrReplaceTempView("parquet_file_view")


def generate(namespace, tables, output):
    from pyspark.sql import SparkSession

    env = os.environ
    env["JAVA_HOME"] = env["SDB_SPARK_JAVA_HOME"]
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    env["AWS_ACCESS_KEY_ID"] = env["MINIO_ACCESS_KEY"]
    env["AWS_SECRET_ACCESS_KEY"] = env["MINIO_SECRET_KEY"]
    env["AWS_REGION"] = "us-east-1"
    settings = {
        "spark.ui.enabled": "false",
        "spark.jars": ",".join(map(str, Path("/opt/sdb-spark/ivy/jars").glob("*.jar"))),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.defaultCatalog": "fixture",
        "spark.sql.catalog.fixture": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.fixture.type": "rest",
        "spark.sql.catalog.fixture.uri": env["ICEBERG_REST_URL"],
        "spark.sql.catalog.fixture.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.fixture.s3.endpoint": f"http://{env['MINIO_HOST']}:{env['MINIO_PORT']}",
        "spark.sql.catalog.fixture.s3.path-style-access": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": "1",
    }
    spark = SparkSession.builder.master("local[1]").appName(namespace).config(map=settings).getOrCreate()
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        for table in tables:
            prepare_input(spark, namespace, table)
            sql = (TABLES / f"{table}.sql").read_text().replace("default.", f"{namespace}.")
            for statement in sql.split(";"):
                if statement.strip():
                    spark.sql(statement)
            if output:
                spark.table(f"{namespace}.{table}").write.parquet(str(output / table))
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("namespace")
    parser.add_argument("tables", nargs="+")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if "SDB_SPARK_JAVA_HOME" in os.environ:
        with tempfile.TemporaryDirectory() as work:
            os.chdir(work)
            generate(args.namespace, args.tables, args.output)
    else:
        run_in_image(args.output)
