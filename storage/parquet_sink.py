"""Idempotent Parquet sinks for foreachBatch (Silver append, Gold snapshot swap).

Spark's ``foreachBatch`` is at-least-once: after a crash the last uncommitted micro-batch is
replayed with the *same* batch id. A plain ``mode("append")`` would then write its rows twice.
``append_partitioned_idempotent`` makes the append exactly-once:

1. the batch is written (overwrite) to ``<staging>/batch=<id>/tgl=.../region=.../part-*.parquet``;
2. any file previously committed by the same batch id is deleted from the target table;
3. every staged file is renamed into its partition as ``part-b<batch_id>-<n>.snappy.parquet``.

Re-running a batch therefore replaces its own files instead of duplicating rows. All file
operations go through the Hadoop FileSystem API, so the same code works on ``file://`` (Docker
bind mount) and ``hdfs://`` paths.

``replace_snapshot`` publishes small Gold tables by writing to a temp directory and swapping it
in with two renames, so the dashboard never reads a half-written file.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence
import uuid

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

BATCH_FILE_PREFIX = "part-b"


def _hadoop(spark: "SparkSession") -> tuple[Any, Any]:
    jvm = spark.sparkContext._jvm  # type: ignore[attr-defined]
    conf = spark.sparkContext._jsc.hadoopConfiguration()  # type: ignore[attr-defined]
    return jvm.org.apache.hadoop.fs.Path, conf


def batch_file_name(batch_id: int, index: int) -> str:
    return f"{BATCH_FILE_PREFIX}{batch_id:010d}-{index:03d}.snappy.parquet"


def append_partitioned_idempotent(
    df: "DataFrame",
    target_path: str,
    staging_root: str,
    batch_id: int,
    partition_cols: Sequence[str],
) -> int:
    """Append ``df`` to a partitioned Parquet table exactly once per ``batch_id``.

    Returns the number of Parquet files committed.
    """
    spark = df.sparkSession
    Path, conf = _hadoop(spark)
    staging = f"{staging_root.rstrip('/')}/batch={batch_id}"

    (
        df.repartition(*partition_cols)  # all rows of one partition value land in one task -> 1 file
        .write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy(*partition_cols)
        .parquet(staging)
    )

    staging_path = Path(staging)
    fs = staging_path.getFileSystem(conf)
    target = Path(target_path)
    fs.mkdirs(target)
    staging_prefix = fs.makeQualified(staging_path).toString().rstrip("/") + "/"

    # 1) undo a previous (partial) commit of this same batch id
    depth_glob = "/".join(["*"] * len(partition_cols))
    previous = fs.globStatus(Path(f"{target_path.rstrip('/')}/{depth_glob}/{BATCH_FILE_PREFIX}{batch_id:010d}-*"))
    for status in previous or []:
        fs.delete(status.getPath(), False)

    # 2) move staged files into place with deterministic names
    staged: list[tuple[str, Any]] = []
    iterator = fs.listFiles(staging_path, True)
    while iterator.hasNext():
        file_path = iterator.next().getPath()
        name = file_path.getName()
        if name.endswith(".parquet") and not name.startswith((".", "_")):
            staged.append((file_path.toString(), file_path))
    staged.sort(key=lambda item: item[0])

    per_dir_index: dict[str, int] = {}
    committed = 0
    for qualified, file_path in staged:
        relative_dir = qualified[len(staging_prefix):].rsplit("/", 1)[0]
        index = per_dir_index.get(relative_dir, 0)
        per_dir_index[relative_dir] = index + 1
        dest_dir = Path(f"{target_path.rstrip('/')}/{relative_dir}")
        fs.mkdirs(dest_dir)
        dest = Path(dest_dir, batch_file_name(batch_id, index))
        if fs.exists(dest):
            fs.delete(dest, False)
        if not fs.rename(file_path, dest):
            raise IOError(f"Failed to commit {qualified} -> {dest.toString()}")
        committed += 1

    fs.delete(staging_path, True)
    return committed


def replace_snapshot(spark: "SparkSession", rows: list[dict[str, Any]], schema: Any, target_path: str,
                     columns: Sequence[str]) -> None:
    """Atomically replace a small Gold Parquet table (one file) with ``rows``."""
    data = [tuple(row.get(col) for col in columns) for row in rows]
    publish_snapshot_df(spark, spark.createDataFrame(data, schema), target_path)


def publish_snapshot_df(spark: "SparkSession", df: "DataFrame", target_path: str) -> None:
    """Atomically replace a small Gold Parquet table (one file) with the contents of ``df``."""
    Path, conf = _hadoop(spark)
    base = target_path.rstrip("/")
    tmp = f"{base}._tmp_{uuid.uuid4().hex[:8]}"
    old = f"{base}._old_{uuid.uuid4().hex[:8]}"
    df.coalesce(1).write.mode("overwrite").option("compression", "snappy").parquet(tmp)

    target = Path(base)
    fs = target.getFileSystem(conf)
    had_old = fs.exists(target)
    if had_old:
        fs.rename(target, Path(old))
    if not fs.rename(Path(tmp), target):
        if had_old:
            fs.rename(Path(old), target)
        raise IOError(f"Failed to publish Gold snapshot {base}")
    if had_old:
        fs.delete(Path(old), True)
