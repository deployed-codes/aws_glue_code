from pyspark.sql import DataFrame

from glue_lib.job.base import BaseJob
from pyspark.sql.functions import col, lit, when
from glue_lib.connector.file import FileReader, FileWriter


# Informatica mapping Mapping_rename_drop_example.
# Every mapping node runs in order inside run(); BaseJob.execute() logs and re-raises any error.
class MappingRenameDropExampleJob(BaseJob):

    def run(self) -> None:

        # Source_file: read the input CSV file from the provided directory/filename
        self.logger.info("Reading source", node="Source_file", table="emp_1.txt")
        SRC_SOURCE_FILE_DIR = self.config["env"]["SRC_SOURCE_FILE_DIR"]
        SRC_SOURCE_FILE_FILE_NAME = self.config["env"]["SRC_SOURCE_FILE_FILE_NAME"]
        SRC_SOURCE_FILE_READ_SCHEMA = "`emp_Id` STRING, `salary` STRING, `rating` STRING"

        df_Source_file = FileReader(spark=self.runtime.spark).read(
            format="csv",
            path=f"{SRC_SOURCE_FILE_DIR}/{SRC_SOURCE_FILE_FILE_NAME}",
            options={"sep": ",", "quote": '"', "escape": '"', "header": "true"},
            schema=SRC_SOURCE_FILE_READ_SCHEMA,
        )

        # Filter_drop_salry_column: keep only rows where emp_Id = '12' and exclude the salary column
        self.logger.info("Filtering rows", node="Filter_drop_salry_column")
        df_Filter_drop_salry_column = (
            df_Source_file
            .filter(col("emp_Id") == "12")
            .select("emp_Id", "rating")
        )

        # Expression: compute v1 = IIF(rating = 'A', 10, 5) and new_salary = v1 * 1000; rename emp_Id -> re_emp_id
        self.logger.info("Applying expression", node="Expression")
        df_Expression = (
            df_Filter_drop_salry_column
            .withColumnRenamed("emp_Id", "re_emp_id")
            .withColumn("v1", when(col("rating") == "A", lit(10)).otherwise(lit(5)))
            .withColumn("new_salary", col("v1") * 1000)
            .select("re_emp_id", "rating", "new_salary")
        )

        # Expression_new: add constant file_name = 'ABC' and project columns in order
        self.logger.info("Applying expression", node="Expression_new")
        df_Expression_new = (
            df_Expression
            .withColumn("file_name", lit("ABC"))
            .select("re_emp_id", "rating", "new_salary", "file_name")
        )

        # Target: write flat-file target. Apply the port-link (re_emp_id -> rating) then select target fields in exact order and write as CSV
        TGT_TARGET_DIR = self.config["env"]["TGT_TARGET_DIR"]
        TGT_TARGET_FILE_NAME = self.config["env"]["TGT_TARGET_FILE_NAME"]
        self.logger.info("Writing target", node="Target", table="Target", path=f"{TGT_TARGET_DIR}/{TGT_TARGET_FILE_NAME}")
        # Apply the port link: rating <- re_emp_id (replace rating with the value of re_emp_id)
        df_Target = df_Expression_new.withColumn("rating", col("re_emp_id"))
        # The target's re_emp_id field is unmapped per lineage, so emit it as NULL (string)
        prepared_df = df_Target.select(
            "file_name",
            "new_salary",
            "rating",
            lit(None).cast("string").alias("re_emp_id"),
        )
        # Assign node output name and write via FileWriter
        df_Target = prepared_df
        FileWriter().write(
            dataframe=df_Target,
            format="csv",
            path=f"{TGT_TARGET_DIR}/{TGT_TARGET_FILE_NAME}",
            mode="overwrite",
            options={"sep": ",", "quote": '"', "escape": '"', "header": "true"},
        )

    def finalize(self) -> None:
        self.logger.info("Finalizing Mapping_rename_drop_example")
