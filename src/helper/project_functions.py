from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DoubleType
from pyspark.sql.functions import col, when, current_timestamp


#Function that defines and returns the schema for the CSV files
def get_health_csv_schema():
    return StructType([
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

#Function to red the CSV file into a DataFrame with metadata
def read_health_data(csv_path, schema):
    return (
        spark
        .read
        .format("csv")
        .option("header", True)
        .schema(schema)
        .load(csv_path)
        .select(
            "*",
            "_metadata.file_name",
            "_metadata.file_modification_time",
            current_timestamp().alias("processing_time")
        )
)
    
#
# Mapping functions for data transformation
#

#Function to convert numeric values to categorical
# Map the HighCholest column to categorical values
def high_cholest_map(col_name):
    return (
        when(col(col_name)==0, "Normal")
        .when(col(col_name)>=1, "High")
        .otherwise("Unknown")
    )

#Map the Age column to categorical age groups
def group_ages_map(col_name):
    return (
        when(col(col_name)<=4, "0 - 4")
        .when((col(col_name)>=5) & (col(col_name)<=6), "5 - 6")
        .when(col(col_name)>=7, "7+")
        .otherwise("Unknown")
    )

#
# Save a DataFrame to Delta Table
#
def save_df_to_delta(df, table, mode):
    (df
     .write
     .format("delta")
     .mode(mode)
     .saveAsTable(table)
    )

#Gold aggregration
def get_cholest_age_agg(catalog, schema, table):
    query = f'''
    CREATE OR REPLACE TABLE {catalog}.{schema}.{table} AS
    SELECT
        HighCholest_Group,
        Age_Group,
        COUNT(*)    AS Total
    FROM {catalog}.{schema}.health_silver_dev
    GROUP BY HighCholest_Group, Age_Group
    '''
    return spark.sql(query)