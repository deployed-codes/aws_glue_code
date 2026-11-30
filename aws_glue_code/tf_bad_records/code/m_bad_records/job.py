from pyspark.sql import DataFrame

from glue_lib.job.base import BaseJob
from pyspark.sql.functions import col
from glue_lib.connector.jdbc import JdbcReader, JdbcWriter


# Informatica mapping m_bad_records.
# Every mapping node runs in order inside run(); BaseJob.execute() logs and re-raises any error.
class BadRecordsJob(BaseJob):

    def run(self) -> None:

        # Source: read the source table via JDBC and project only the required ports
        self.logger.info("Reading source", node="Source", table="src_bad_records1", connection=self.config["env"]["JDBC_URL_POSTGRES_JDBC"])
        JDBC_URL_POSTGRES_JDBC = self.config["env"]["JDBC_URL_POSTGRES_JDBC"]
        JDBC_USER_POSTGRES_JDBC = self.config["env"]["JDBC_USER_POSTGRES_JDBC"]
        SRC_SOURCE_SCHEMA = self.config["env"]["SRC_SOURCE_SCHEMA"]
        SRC_SOURCE_TABLE = self.config["env"]["SRC_SOURCE_TABLE"]
        # call the configured JdbcReader and immediately project the exact output fields
        df_Source = JdbcReader(spark=self.runtime.spark).read(
            url=JDBC_URL_POSTGRES_JDBC,
            properties={"user": JDBC_USER_POSTGRES_JDBC},
            table=f"{SRC_SOURCE_SCHEMA}.{SRC_SOURCE_TABLE}",
        ).select("id", "nam", "emp_id", "dept_id")

        # Expression: pass through incoming columns unchanged
        self.logger.info("Applying expression", node="Expression")
        df_Expression = df_Source.select("id", "nam", "emp_id", "dept_id")

        # Target: select final columns (with target casts) and write via JdbcWriter (append)
        TGT_TARGET_SCHEMA = self.config["env"]["TGT_TARGET_SCHEMA"]
        TGT_TARGET_TABLE = self.config["env"]["TGT_TARGET_TABLE"]
        self.logger.info("Writing target", node="Target", table=f"{TGT_TARGET_SCHEMA}.{TGT_TARGET_TABLE}", connection=JDBC_URL_POSTGRES_JDBC)
        # apply the target cast for emp_id -> INT and assign df_Target
        df_Target = df_Expression.select(
            col("id"),
            col("nam"),
            col("emp_id").cast("int").alias("emp_id"),
            col("dept_id"),
        )
        # perform the JDBC write using the provided io_call signature
        JdbcWriter().write(
            dataframe=df_Target,
            url=JDBC_URL_POSTGRES_JDBC,
            table=f"{TGT_TARGET_SCHEMA}.{TGT_TARGET_TABLE}",
            mode="append",
            properties={"user": JDBC_USER_POSTGRES_JDBC},
        )

    def finalize(self) -> None:
        self.logger.info("Finalizing m_bad_records")
