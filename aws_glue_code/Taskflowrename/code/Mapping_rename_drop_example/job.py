from pyspark.sql import DataFrame

from glue_lib.job.base import BaseJob
from pyspark.sql.functions import col, when, lit
from glue_lib.connector.file import FileReader, FileWriter


# Informatica mapping Mapping_rename_drop_example.
# Every mapping node runs in order inside run(); BaseJob.execute() logs and re-raises any error.
class MappingRenameDropExampleJob(BaseJob):

    def run(self) -> None:

        # Source_file: Read CSV source file via FileReader and project required columns
        self.logger.info("Reading source", node="Source_file", table="emp_1.txt")
        SRC_SOURCE_FILE_DIR = self.config["env"]["SRC_SOURCE_FILE_DIR"]
        SRC_SOURCE_FILE_FILE_NAME = self.config["env"]["SRC_SOURCE_FILE_FILE_NAME"]
        SRC_SOURCE_FILE_READ_SCHEMA = "`emp_Id` STRING, `salary` STRING, `rating` STRING"
        # Read the CSV via the provided FileReader call and immediately project only required columns
        df_source_read = FileReader(spark=self.runtime.spark).read(
            format="csv",
            path=f"{SRC_SOURCE_FILE_DIR}/{SRC_SOURCE_FILE_FILE_NAME}",
            options={"sep": ",", "quote": '"', "escape": '"', "header": "true"},
            schema=SRC_SOURCE_FILE_READ_SCHEMA,
        )
        df_Source_file = df_source_read.select("emp_Id", "rating")

        # Filter_drop_salry_column: filter rows where emp_Id = '12' and drop salary column
        self.logger.info("Filtering rows", node="Filter_drop_salry_column")
        # salary was not projected downstream from the Source, so selecting the declared output fields ensures it is dropped
        df_Filter_drop_salry_column = (
            df_Source_file
            .filter(col("emp_Id") == "12")
            .select("emp_Id", "rating")
        )

        # Expression: apply input-edge rename emp_Id -> re_emp_id and compute new_salary based on rating
        self.logger.info("Applying expression", node="Expression")
        # apply the input rename first
        df_expr_in = df_Filter_drop_salry_column.withColumnRenamed("emp_Id", "re_emp_id")
        # compute intermediate v1 = IIF(rating='A', 10, 5) then new_salary = v1 * 1000
        df_expr_tmp = df_expr_in.withColumn("v1", when(col("rating") == "A", lit(10)).otherwise(lit(5)))
        df_Expression = (
            df_expr_tmp
            .withColumn("new_salary", col("v1") * 1000)
            .select("re_emp_id", "rating", "new_salary")
        )

        # Expression_new: add literal column file_name with value 'ABC'
        self.logger.info("Applying expression", node="Expression_new")
        df_Expression_new = (
            df_Expression
            .withColumn("file_name", lit("ABC"))
            .select("re_emp_id", "rating", "new_salary", "file_name")
        )

        # Target: write final delimited flat file target via FileWriter
        TGT_TARGET_DIR = self.config["env"]["TGT_TARGET_DIR"]
        TGT_TARGET_FILE_NAME = self.config["env"]["TGT_TARGET_FILE_NAME"]
        self.logger.info("Writing target", node="Target", table="Target", path=f"{TGT_TARGET_DIR}/{TGT_TARGET_FILE_NAME}")
        # select target columns in the exact order and apply target casts where declared
        df_for_write = df_Expression_new.select(
            col("file_name").cast("string").alias("file_name"),
            col("new_salary").cast("string").alias("new_salary"),
            col("re_emp_id").alias("rating"),
        )
        # re_emp_id are unmapped in IICS -> left to DB default/NULL
        FileWriter().write(
            dataframe=df_for_write,
            format="csv",
            path=f"{TGT_TARGET_DIR}/{TGT_TARGET_FILE_NAME}",
            mode="overwrite",
            options={"sep": ",", "quote": '"', "escape": '"', "header": "true"},
        )

        # assign final df name for downstream consistency
        df_Target = df_for_write

    def finalize(self) -> None:
        self.logger.info("Finalizing Mapping_rename_drop_example")
