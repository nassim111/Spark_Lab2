from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import time 
from pyspark.sql.types import StructType, StructField, StringType, DoubleType,DateType


spark = (
SparkSession.builder
.appName("Day1-DataExploration")
.master("spark://spark-master:7077")
.config("spark.driver.memory", "2g")
.getOrCreate()
)

spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
    
# Load customers dataset
customers = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/opt/spark/data/ecommerce/customers.csv")


# Load products dataset
products = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/opt/spark/data/ecommerce/products.csv")


# Load orders dataset
orders = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/opt/spark/data/ecommerce/orders.csv")

# Print confirmation messages
print("=== Data Load Success ===")
print(f"Customers loaded: {customers.count()} records")
print(f"Products loaded: {products.count()} records")
print(f"Orders loaded: {orders.count()} records")


# Show schemas to verify data types
print("\n=== Schemas ===")
print("Customers schema:")
customers.printSchema()

print("\nProducts schema:")
products.printSchema()

print("\nOrders schema:")
orders.printSchema()

# Show sample data
print("\n=== Sample Data ===")
print("Customers sample:")
customers.show(5)

print("Products sample:")
products.show(5)

print("Orders sample:")
orders.show(5)

# Total number of customers
print("Total number of customers :")
print(customers.count())

print("Total number of products :")
print(products.count())

print("Total number of orders :")
print(orders.count())

#2.6 Data quality checks

null_counts_customers = customers.select([
    count(when(col(c).isNull(), c)).alias(c) 
    for c in customers.columns
])
print("number of nulls per column in cusomers DataFrame: ")
null_counts_customers.show(truncate=False)


null_counts_orders = orders.select([
    count(when(col(c).isNull(), c)).alias(c) 
    for c in orders.columns
])

print("number of nulls per column in orders DataFrame: ")
null_counts_orders.show(truncate=False)


null_counts_products = products.select([
    count(when(col(c).isNull(), c)).alias(c) 
    for c in products.columns
])

print("number of nulls per column in products DataFrame: ")
null_counts_products.show(truncate=False)

#Check for duplicate IDs: 

total_customers=customers.count()
distinct_customers_ids=customers.select("customerNumber").distinct().count()
customer_duplicates = total_customers - distinct_customers_ids

print("customers.count() :",total_customers)
print("customerNumber :",distinct_customers_ids)
print("Number of duplicate customers :",customer_duplicates)

#2.7 Exploratory analysis 

## group by customers
customers_by_segment= customers.groupBy("customerSegment")\
                    .count()\
                    .orderBy("count",ascending=False)
print("=== CUSTOMERS BY SEGMENT ===")
customers_by_segment.show()

print("=== Top 10 countries by customer count ===")
##Top 10 countries by customer count
top_countries=customers.groupBy("country")\
             .count()\
             .orderBy("count",ascending=False)\
             .limit(10)
top_countries.show()

print("=== Orders by status ===")
##Orders by status
orders_by_status=orders.groupBy("status")\
                 .count()\
                 .orderBy("count",ascending=False)
orders_by_status.show()

print("=== Orders by payment method ===")
##Orders by payment method 
orders_by_payment=orders.groupBy("paymentMethod")\
                  .count()\
                  .orderBy("count",Ascending=False)
orders_by_payment.show()

print("=== Products by category  ===")
##Products by category 
products_by_category=products.groupBy("productCategory")\
                     .count()
products_by_category.show()

#2.8 Numerical analysis
print("=== Order amount statistics  ===")
## Order amount statistics (from orders.totalAmount ):
stats = orders.agg(
    count("totalAmount").alias("count"),
    min("totalAmount").alias("min"),
    max("totalAmount").alias("max"),
    avg("totalAmount").alias("average"),
    sum("totalAmount").alias("total_sum")    
)
stats.show()

print("=== Credit limit statistics by segment ===")
##Credit limit statistics by segment (grouped by customerSegment ):
creditlimit_by_segment=customers.groupBy("customerSegment").agg(
                      count("creditLimit").alias("count"),
                      avg("creditLimit").alias("average_credit"),
                      max("creditLimit").alias("max_credit"))

creditlimit_by_segment.show()

print("=== Product price statistics ===")
## Product price statistics: 
products_stats=products.agg(
               min("buyPrice").alias("min_buyPrice"),
               max("buyPrice").alias("max_buyPrice"),
               avg("buyPrice").alias("avg_buyPrice"),
               min("MSRP").alias("min_MSRP"),
               max("MSRP").alias("max_MSRP"),
               avg("MSRP").alias("avg_MSRP")

)
products_stats.show()


print("===  Summary report ===")
#2.9 Summary report export 
total_customers = customers.count() 
total_products=products.count()
total_orders=orders.count()
total_revenue=orders.agg(sum("totalAmount")).collect()[0][0]
avg_order_value = orders.agg(avg("totalAmount")).collect()[0][0]

# Création du DataFrame de synthèse
summary_data = [
    ("Total number of customers", float(total_customers)),
    ("Total number of products", float(total_products)),
    ("Total number of orders", float(total_orders)),
    ("Total revenue", float(total_revenue)),
    ("Average order value", float(avg_order_value))
]

# Schéma pour le DataFrame de sortie
schema = StructType([
    StructField("Metric", StringType(), True),
    StructField("Value", DoubleType(), True)
])              

summary_df = spark.createDataFrame(summary_data, schema)

summary_df.show(truncate=False) 

summary_df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("/opt/spark/data/ecommerce/summary/")


print("###################### Part C — Business Questions with Spark ################")
# Question 1 — Country with highest total credit limit 


print("=============Country with highest total credit limit =============")
country_hiest_cridctlimit=customers.groupBy("country").agg(
                          sum("creditLimit").alias("sum_creditLimit"),
                          )\
                          .orderBy("sum_creditLimit",Ascending=False)\
                          .limit(1)
country_hiest_cridctlimit.show()

#Question 2 — Most common order status
print("================== Most common order status ====================")
frequent_order_status=orders.groupBy("status")\
                      .count()\
                      .orderBy("count",Ascending=False)\
                      .limit(1)   
frequent_order_status.show() 

#Question 3 — Product category with most stock
print("============= Product category with most stock=========================")
largest_total_quantityInStock=products.groupBy("productCategory").agg(
                              sum("quantityInStock").alias("total_quantityInStock")
                              )\
                              .orderBy("total_quantityInStock",Ascending=False)

largest_total_quantityInStock.show()

#Question 4 — Percentage of Enterprise customers
result = customers.select(
    (count(when(col("customerSegment") == "Enterprise", 1)) / count("*") * 100)
    .alias("enterprise_percentage")
).collect()

percentage = result[0]["enterprise_percentage"]
print(f"Percentage of Enterprise customers: {percentage:.2f}%")


print("===============Distribution of orders by month========================")
#Question 5 — Distribution of orders by month
orders_by_month = orders.groupBy(
    month(col("orderDate")).alias("month")
).agg(
    count("*").alias("order_count")
).orderBy("month")

orders_by_month.show(12)
print("#######################################################################")
spark.stop()