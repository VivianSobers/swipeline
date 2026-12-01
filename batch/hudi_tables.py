from pyspark.sql.types import (
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# Table S3A paths
TABLE_TRANSACTIONS = "s3a://swipeline/ledger/transactions"
TABLE_LEDGER_EVENTS = "s3a://swipeline/ledger/ledger_events"
TABLE_SETTLEMENT_POSTINGS = "s3a://swipeline/ledger/settlement_postings"
TABLE_SETTLEMENT_POSITIONS = "s3a://swipeline/ledger/settlement_positions"

# Hudi record key, precombine key, and partition field names
KEY_TRANSACTIONS = "transaction_id"
PRECOMBINE_TRANSACTIONS = "state_version"
PARTITION_TRANSACTIONS = "authorization_date"

KEY_LEDGER_EVENTS = "event_id"
PRECOMBINE_LEDGER_EVENTS = "event_revision"
PARTITION_LEDGER_EVENTS = "ingest_date"

KEY_SETTLEMENT_POSTINGS = "posting_id"
PRECOMBINE_SETTLEMENT_POSTINGS = "posting_revision"
PARTITION_SETTLEMENT_POSTINGS = "posting_date"

# Schemas for Hudi COW tables
SCHEMA_TRANSACTIONS = StructType(
    [
        StructField("transaction_id", StringType(), False),
        StructField("run_id", StringType(), False),
        StructField("card_id", StringType(), False),
        StructField("merchant_id", StringType(), False),
        StructField("mcc", StringType(), False),
        StructField("issuer_bank_id", StringType(), False),
        StructField("acquirer_bank_id", StringType(), False),
        StructField("currency", StringType(), False),
        StructField("authorized_amount", LongType(), False),
        StructField("decision_id", StringType(), False),
        StructField("decision", StringType(), False),
        StructField("decision_source", StringType(), False),
        StructField("decision_reason", StringType(), True),
        StructField("decision_flags", ArrayType(StringType()), True),
        StructField("rule_version", StringType(), True),
        StructField("reference_version", StringType(), True),
        StructField("status", StringType(), False),
        StructField("latest_applied_sequence", LongType(), False),
        StructField("cleared_amount", LongType(), False),
        StructField("reversed_amount", LongType(), False),
        StructField("charged_back_amount", LongType(), False),
        StructField("original_event_time_ms", LongType(), False),
        StructField("latest_lifecycle_time_ms", LongType(), False),
        StructField("state_hash", StringType(), False),
        StructField("state_version", LongType(), False),
        StructField("authorization_date", StringType(), False),
    ]
)

SCHEMA_LEDGER_EVENTS = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_revision", LongType(), False),
        StructField("event_type", StringType(), False),
        StructField("transaction_id", StringType(), False),
        StructField("run_id", StringType(), False),
        StructField("logical_seq", LongType(), False),
        StructField("payload_json", StringType(), False),
        StructField("payload_hash", StringType(), False),
        StructField("validation_state", StringType(), False),
        StructField("original_event_time_ms", LongType(), False),
        StructField("first_ingest_time_ms", LongType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingest_date", StringType(), False),
    ]
)

SCHEMA_SETTLEMENT_POSTINGS = StructType(
    [
        StructField("posting_id", StringType(), False),
        StructField("posting_revision", LongType(), False),
        StructField("event_id", StringType(), False),
        StructField("transaction_id", StringType(), False),
        StructField("run_id", StringType(), False),
        StructField("issuer_bank_id", StringType(), False),
        StructField("acquirer_bank_id", StringType(), False),
        StructField("currency", StringType(), False),
        StructField("signed_principal", LongType(), False),
        StructField("signed_interchange", LongType(), False),
        StructField("fee_schedule_version", StringType(), False),
        StructField("original_business_date", StringType(), False),
        StructField("posting_date", StringType(), False),
        StructField("adjustment_reason", StringType(), True),
        StructField("batch_id", StringType(), False),
    ]
)

SCHEMA_SETTLEMENT_POSITIONS = StructType(
    [StructField(name, StringType(), False) for name in (
        "position_id", "run_id", "settlement_date", "bank_id", "currency",
        "manifest_hash", "business_checksum",
    )] + [StructField(name, LongType(), False) for name in (
        "result_revision", "gross_receivable", "gross_payable",
        "interchange_receivable", "interchange_payable", "net_receivable", "posting_count",
    )]
)

HUDI_OPTIONS_SETTLEMENT_POSITIONS = {
    "hoodie.table.name": "settlement_positions",
    "hoodie.datasource.write.recordkey.field": "position_id",
    "hoodie.datasource.write.precombine.field": "result_revision",
    "hoodie.datasource.write.partitionpath.field": "settlement_date",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
}

HUDI_OPTIONS_TRANSACTIONS = {
    "hoodie.table.name": "transactions",
    "hoodie.datasource.write.recordkey.field": KEY_TRANSACTIONS,
    "hoodie.datasource.write.precombine.field": PRECOMBINE_TRANSACTIONS,
    "hoodie.datasource.write.partitionpath.field": PARTITION_TRANSACTIONS,
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
}

HUDI_OPTIONS_LEDGER_EVENTS = {
    "hoodie.table.name": "ledger_events",
    "hoodie.datasource.write.recordkey.field": KEY_LEDGER_EVENTS,
    "hoodie.datasource.write.precombine.field": PRECOMBINE_LEDGER_EVENTS,
    "hoodie.datasource.write.partitionpath.field": PARTITION_LEDGER_EVENTS,
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
}

HUDI_OPTIONS_SETTLEMENT_POSTINGS = {
    "hoodie.table.name": "settlement_postings",
    "hoodie.datasource.write.recordkey.field": KEY_SETTLEMENT_POSTINGS,
    "hoodie.datasource.write.precombine.field": PRECOMBINE_SETTLEMENT_POSTINGS,
    "hoodie.datasource.write.partitionpath.field": PARTITION_SETTLEMENT_POSTINGS,
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.archive.beyond.savepoint": "false",
}


def is_hudi_table(spark, path: str) -> bool:
    """Checks whether a valid Hudi table metadata directory exists at path."""
    sc = spark.sparkContext
    conf = sc._jsc.hadoopConfiguration()
    hpath = sc._gateway.jvm.org.apache.hadoop.fs.Path(path + "/.hoodie")
    fs = hpath.getFileSystem(conf)
    return bool(fs.exists(hpath))


def init_tables(
    spark,
    table_paths: dict[str, str] | None = None,
) -> None:
    """Initializes empty queryable Hudi COW tables at declared paths if they do not exist."""
    if table_paths is None:
        table_paths = {
            "transactions": TABLE_TRANSACTIONS,
            "ledger_events": TABLE_LEDGER_EVENTS,
            "settlement_postings": TABLE_SETTLEMENT_POSTINGS,
        }

    definitions = [
        ("transactions", SCHEMA_TRANSACTIONS, HUDI_OPTIONS_TRANSACTIONS),
        ("ledger_events", SCHEMA_LEDGER_EVENTS, HUDI_OPTIONS_LEDGER_EVENTS),
        ("settlement_postings", SCHEMA_SETTLEMENT_POSTINGS, HUDI_OPTIONS_SETTLEMENT_POSTINGS),
    ]

    for name, schema, options in definitions:
        path = table_paths.get(name)
        if not path:
            continue
        if not is_hudi_table(spark, path):
            empty_df = spark.createDataFrame([], schema=schema)
            (
                empty_df.write.format("hudi")
                .options(**options)
                .mode("append")
                .save(path)
            )


def write_hudi_table(
    df,
    table_name: str,
    path: str | None = None,
    operation: str = "upsert",
    coordinator=None,
) -> None:
    """Writes a DataFrame to the specified Hudi COW table using declared table options."""
    options_map = {
        "transactions": (HUDI_OPTIONS_TRANSACTIONS, TABLE_TRANSACTIONS),
        "ledger_events": (HUDI_OPTIONS_LEDGER_EVENTS, TABLE_LEDGER_EVENTS),
        "settlement_postings": (
            HUDI_OPTIONS_SETTLEMENT_POSTINGS,
            TABLE_SETTLEMENT_POSTINGS,
        ),
    }

    if table_name not in options_map:
        raise ValueError(f"Unknown Hudi table name: {table_name}")

    base_options, default_path = options_map[table_name]
    target_path = path or default_path

    options = dict(base_options)
    options["hoodie.datasource.write.operation"] = operation

    if table_name != "settlement_postings":
        df.write.format("hudi").options(**options).mode("append").save(target_path)
        return
    from batch.db import BatchCoordinator
    table = coordinator or BatchCoordinator()
    locked = False
    try:
        locked = table.acquire_advisory_lock()
        if not locked:
            raise RuntimeError("Posting writer lock is busy")
        protected = table.get_protected_posting_dates()
        if protected:
            if operation not in ("insert", "upsert", "delete"):
                raise RuntimeError("Frozen posting date prevents bulk mutation")
            incoming = [row.asDict() for row in df.collect()]
            existing = {}
            if is_hudi_table(df.sparkSession, target_path):
                snapshot = df.sparkSession.read.format("hudi").load(target_path)
                rows = snapshot.filter(snapshot.posting_id.isin([row["posting_id"] for row in incoming]))
                existing = {row.posting_id: row.asDict() for row in rows.collect()}
            writable = []
            for row in incoming:
                previous = existing.get(row["posting_id"])
                if (row["posting_date"] in protected
                        or previous and previous["posting_date"] in protected):
                    if (operation == "delete" or previous is None
                            or any(previous.get(key) != value for key, value in row.items())):
                        raise RuntimeError("Frozen posting date cannot be modified")
                else:
                    writable.append(row)
            if not writable:
                return
            df = df.sparkSession.createDataFrame(writable, df.schema)
        df.write.format("hudi").options(**options).mode("append").save(target_path)
    finally:
        if locked:
            table.release_advisory_lock()
        if coordinator is None:
            table.close()


class HudiPostingTable:
    def __init__(self, spark, path=TABLE_SETTLEMENT_POSTINGS):
        self.spark = spark
        self.path = path

    def latest_instant(self):
        init_tables(self.spark, {"settlement_postings": self.path})
        instant = self._completed_timeline().lastInstant()
        if not instant.isPresent():
            raise RuntimeError("Missing completed posting instant")
        return instant.get().requestedTime()

    def _completed_timeline(self):
        sc = self.spark.sparkContext
        jvm = sc._jvm
        conf = jvm.org.apache.hudi.storage.hadoop.HadoopStorageConfiguration(sc._jsc.hadoopConfiguration())
        meta = jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(self.path).build()
        return meta.getCommitsTimeline().filterCompletedInstants()

    def read_frozen(self, run_id, day, frozen_posting_instant, posting_count, posting_digest):
        from batch.postings import posting_digests

        try:
            if (not frozen_posting_instant or not is_hudi_table(self.spark, self.path)
                    or not self._completed_timeline().containsInstant(frozen_posting_instant)):
                raise ValueError("Missing completed posting instant")
            snapshot = (self.spark.read.format("hudi")
                        .option("as.of.instant", frozen_posting_instant).load(self.path))
            rows = [row.asDict() for row in snapshot.filter(
                (snapshot.posting_date == day) & (snapshot.run_id == run_id)
            ).select(*SCHEMA_SETTLEMENT_POSTINGS.fieldNames()).collect()]
            _, content = posting_digests(run_id, day, rows)
        except Exception as exc:
            raise RuntimeError(f"Frozen posting integrity error: unavailable snapshot "
                               f"{run_id}/{day} at {frozen_posting_instant}") from exc
        if len(rows) != posting_count or content != {"count": posting_count, "sum": posting_digest}:
            raise RuntimeError(f"Frozen posting integrity error: expected count={posting_count} "
                               f"digest={posting_digest}; actual count={len(rows)} digest={content['sum']}")
        return rows

    def savepoint(self, instant):
        path = self.path.replace("'", "''")
        saved = self.spark.sql(f"CALL show_savepoints(path => '{path}')").collect()
        if instant in {row[0] for row in saved}:
            return
        instant = instant.replace("'", "''")
        result = self.spark.sql(
            f"CALL create_savepoint(path => '{path}', commit_time => '{instant}')").collect()
        if not result or result[0][0] is not True:
            raise RuntimeError("Posting savepoint failed")
