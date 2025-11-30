import pytest
from pyspark.sql import SparkSession

from pyspark.testing.utils import assertSchemaEqual, assertDataFrameEqual

from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DoubleType
from pyspark.sql.functions import col, when, current_timestamp
import importlib
import os
import sys

currenth_path = os.getcwd()

from src.helper import project_functions as pf
#importlib.reload(pf)

# pytest fixture to set up a Spark Session for the tests 
@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder.getOrCreate()
    yield spark


def test_get_health_csv_schema_match():
    actual_schema = pf.get_health_csv_schema()
    
    expected_schema = StructType([
    StructField('ID', IntegerType(), True),
    StructField('PII', StringType(), True),
    StructField('date', DateType(), True),
    StructField('HighCholest', IntegerType(), True),
    StructField('HighBP', DoubleType(), True),
    StructField('BMI', DoubleType(), True),
    StructField('Age', DoubleType(), True),
    StructField('Education', DoubleType(), True),
    StructField('income', IntegerType(), True)
    ])

    assertSchemaEqual(actual_schema, expected_schema)
    print("Test passed")

def test_high_cholest_column_valid_map(spark):
    data = [(0,), (1,), (None,)]

    sample_df = spark.createDataFrame(data, ["value"])

    actual_df = sample_df.withColumn("actual", pf.high_cholest_map("value"))

    expected_data = [(0, "Normal"), (1, "High"), (None, "Unknown")]
    expected_df = spark.createDataFrame(expected_data, ["value", "actual"])
        
    assertDataFrameEqual(actual_df, expected_df)
    print("Test passed")