from pyspark.sql import DataFrame

from glue_lib.job.base import BaseJob
from glue_lib.connector.jdbc import JdbcReader, JdbcWriter


# Informatica mapping m_partition.
# Every mapping node runs in order inside run(); BaseJob.execute() logs and re-raises any error.
class PartitionJob(BaseJob):

    def run(self) -> None:

        # Source: read the source table via JDBC and project required ports
        JDBC_URL_POSTGRES_IICS = self.config["env"]["JDBC_URL_POSTGRES_IICS"]
        JDBC_USER_POSTGRES_IICS = self.config["env"]["JDBC_USER_POSTGRES_IICS"]
        SRC_SOURCE_SCHEMA = self.config["env"]["SRC_SOURCE_SCHEMA"]
        SRC_SOURCE_TABLE = self.config["env"]["SRC_SOURCE_TABLE"]
        BD = self.config["env"]["BD"]

        self.logger.info("Reading source", node="Source", table="src_partition", connection=JDBC_URL_POSTGRES_IICS)
        sql_query = f"""select
    acct_id,
    src_system,
    acct_bal,
    business_dt
from
    {SRC_SOURCE_SCHEMA}.{SRC_SOURCE_TABLE}
where
    business_dt = {BD}
"""

        df_read = JdbcReader(spark=self.runtime.spark).read(
            url=JDBC_URL_POSTGRES_IICS,
            properties={"user": JDBC_USER_POSTGRES_IICS},
            query=sql_query,
        )

        df_Source = df_read.select("acct_id", "src_system", "acct_bal", "business_dt")

        # Target: select output fields and write via JDBC (overwrite, truncate)
        TGT_TARGET_SCHEMA = self.config["env"]["TGT_TARGET_SCHEMA"]
        TGT_TARGET_TABLE = self.config["env"]["TGT_TARGET_TABLE"]

        self.logger.info("Writing target", node="Target", table=f"{TGT_TARGET_SCHEMA}.{TGT_TARGET_TABLE}", connection=JDBC_URL_POSTGRES_IICS)
        df_Target = df_Source.select("acct_id", "src_system", "acct_bal", "business_dt")
        JdbcWriter().write(
            dataframe=df_Target,
            url=JDBC_URL_POSTGRES_IICS,
            table=f"{TGT_TARGET_SCHEMA}.{TGT_TARGET_TABLE}",
            mode="overwrite",
            properties={"user": JDBC_USER_POSTGRES_IICS},
            options={"truncate": "true"},
        )

    def finalize(self) -> None:
        self.logger.info("Finalizing m_partition")
