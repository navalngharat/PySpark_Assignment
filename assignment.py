from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (SparkSession.builder
        .appName("assignment")
        .getOrCreate())

df = spark.read.csv(path="servicer1.csv", header=True)

#Distinct values present in the LOAN_PROGRAM column
print("Distinct LOAN_PROGRAM values:\n")
df.select("LOAN_PROGRAM").distinct().show()

#Distinct values present in the OWNERSHIP_TYPE column
print("Distinct OWNERSHIP_TYPE values:\n")
df.select("OWNERSHIP_TYPE").distinct().show()

#Row count where LOAN_PROGRAM is "DRAW"
row_count = df.where(col("LOAN_PROGRAM")=="DRAW").count()
print(f"Total rows with LOAN_PROGRAM value as DRAW:{row_count}")

#Row count where PROPERTY_STATE is either "GA" or "CA"
row_count = df.filter(df.PROPERTY_STATE.isin("GA","CA")).count()
print(f"Total rows with PROPERTY_STATE value as GA or CA:{row_count}")

#Row count where PROPERTY_CITY starts with the letter "A"
row_count = df.filter(df.PROPERTY_STATE.like("A%")).count()
print(f"Total rows with PROPERTY_CITY value starting with A:{row_count}")

#Group the data by OWNERSHIP_TYPE and return the count of records in each group
print("Distribution of rows per OWNERSHIP_TYPE:\n")
df.groupBy(df.OWNERSHIP_TYPE).count().show()

spark.stop()