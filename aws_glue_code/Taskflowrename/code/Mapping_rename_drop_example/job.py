from pyspark.sql import DataFrame

from glue_lib.job.base import BaseJob
from pyspark.sql.functions import col, when, lit
from glue_lib.connector.file import FileReader, FileWriter


# Informatica mapping Mapping_rename_drop_example.
# Every mapping node runs in order inside run(); BaseJob.execute() logs and re-raises any error.
class MappingRenameDropExampleJob(BaseJob):

    def run(self) -> None:

        # Source_file: read the delimited source file into a DataFrame and project required columns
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
        # project only the columns consumed downstream
        df_Source_file = df_Source_file.select("emp_Id", "rating")

        # Filter_drop_salry_column: keep rows where emp_Id = '12' and drop salary by selecting only output fields
        self.logger.info("Filtering rows", node="Filter_drop_salry_column")
        df_Filter_drop_salry_column = df_Source_file.filter(col("emp_Id") == "12").select("emp_Id", "rating")

        # Expression: rename emp_Id -> re_emp_id, compute v1 and derive new_salary
        self.logger.info("Applying expression", node="Expression")
        # apply input rename first
        df_expr_in = df_Filter_drop_salry_column.withColumnRenamed("emp_Id", "re_emp_id")
        # compute local variable v1 then new_salary, then select outputs in exact order
        df_Expression = (
            df_expr_in
            .withColumn("v1", when(col("rating") == "A", lit(10)).otherwise(lit(5)))
            .withColumn("new_salary", (col("v1") * lit(1000)).cast("int"))
            .select("re_emp_id", "rating", "new_salary")
        )

        # Expression_new: pass through re_emp_id, rating, new_salary and add literal file_name = 'ABC'
        self.logger.info("Applying expression", node="Expression_new")
        df_Expression_new = (
            df_Expression
            .withColumn("file_name", lit("ABC"))
            .select("re_emp_id", "rating", "new_salary", "file_name")
        )

        # Target: prepare final flat-file columns in order and write as CSV (overwrite)
        self.logger.info("Writing target", node="Target")
        TGT_TARGET_DIR = self.config["env"]["TGT_TARGET_DIR"]
        TGT_TARGET_FILE_NAME = self.config["env"]["TGT_TARGET_FILE_NAME"]
        # map rating from re_emp_id (replacing existing rating), then select final fields and apply target casts
        # final output_fields order: file_name, new_salary, rating
        # re_emp_id is unmapped in IICS -> left to DB default/NULL
        df_Target = (
            df_Expression_new
            .withColumn("rating", col("re_emp_id"))
            .select(
                col("file_name").cast("string").alias("file_name"),
                col("new_salary").cast("string").alias("new_salary"),
                col("rating"),
            )
        )
        # re_emp_id are unmapped in IICS -> left to DB default/NULL
        FileWriter().write(
            dataframe=df_Target,
            format="csv",
            path=f"{TGT_TARGET_DIR}/{TGT_TARGET_FILE_NAME}",
            mode="overwrite",
            options={"sep": ",", "quote": '"', "escape": '"', "header": "true"},
        )

    def finalize(self) -> None:
        self.logger.info("Finalizing Mapping_rename_drop_example")
