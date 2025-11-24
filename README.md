# Projet d'Analyse Ecommerce avec Apache Spark

## 📋 Table des Matières
- [Aperçu du Projet](#aperçu-du-projet)
- [Architecture du Projet](#architecture-du-projet)
- [Partie B - Exploration des Données](#partie-b---exploration-des-données)
- [Partie C - Questions ](#partie-c---questions)
- [Notes sur la Qualité des Données](#notes-sur-la-qualité-des-données)

## Aperçu du Projet

Ce projet implémente une analyse complète de données ecommerce en utilisant **Apache Spark** pour le traitement distribué de données. L'analyse couvre le chargement des données, les contrôles de qualité, l'exploration des données et la réponse aux questions métier spécifiques.

## Architecture du Projet
```
project-root/
│
├── ecommerce/
│   ├── customers.csv
│   ├── products.csv
│   ├── orders.csv
│   └── summary/
│       └── part-0000-*.csv
│
├── scripts/
│   └── lab2_explore_data.py
│
└── README.md
```
## Part B — Load & Explore Data with Spark
  ### Inspect schemas
```
=== Data Load Success ===
Customers loaded: 1009 records
Products loaded: 104 records
Orders loaded: 5007 records

=== Schemas ===
Customers schema:
root
 |-- customerNumber: integer (nullable = true)
 |-- customerName: string (nullable = true)
 |-- contactFirstName: string (nullable = true)
 |-- contactLastName: string (nullable = true)
 |-- phone: string (nullable = true)
 |-- addressLine1: string (nullable = true)
 |-- city: string (nullable = true)
 |-- state: string (nullable = true)
 |-- country: string (nullable = true)
 |-- creditLimit: double (nullable = true)
 |-- customerSegment: string (nullable = true)


Products schema:
root
 |-- productCode: string (nullable = true)
 |-- productName: string (nullable = true)
 |-- productCategory: string (nullable = true)
 |-- quantityInStock: double (nullable = true)
 |-- buyPrice: double (nullable = true)
 |-- MSRP: double (nullable = true)


Orders schema:
root
 |-- orderNumber: integer (nullable = true)
 |-- orderDate: date (nullable = true)
 |-- requiredDate: date (nullable = true)
 |-- status: string (nullable = true)
 |-- customerNumber: integer (nullable = true)
 |-- totalAmount: double (nullable = true)
 |-- paymentMethod: string (nullable = true)
 ```
 ### Data preview
 ``` 
==================================== Sample Data ========================================
Customers sample:
+--------------+--------------------+----------------+---------------+-------------------+--------------------+-------------+--------------+-------+-----------+---------------+
|customerNumber|        customerName|contactFirstName|contactLastName|              phone|        addressLine1|         city|         state|country|creditLimit|customerSegment|
+--------------+--------------------+----------------+---------------+-------------------+--------------------+-------------+--------------+-------+-----------+---------------+
|             1|     Gibson and Sons|          Justin|            Lee|       778-209-4949|06168 Potter Cour...|  Randalltown|     Louisiana|  China|   25506.43|      Corporate|
|             2|          Golden PLC|          Carlos|          Brown|+1-450-964-7996x293|    096 Shannon Rest|Lake Michelle|South Carolina|    USA|   93653.17| Small Business|
|             3|            King LLC|           David|        Ramirez|(664)740-6466x77321|457 Ryan Pines Ap...| Lake Phillip|    New Mexico|  India|    68221.4|     Government|
|             4|       Simpson-Hicks|         Jessica|         Coffey|      (216)453-5428|09281 Martinez Ro...|   Rojasville|        Nevada|  Japan|   98674.55| Small Business|
|             5|Huffman, Cole and...|          Johnny|          Ortiz|         7958583635|    4349 Reed Avenue|   Fostertown|     Louisiana|     UK|   52349.72|      Corporate|
+--------------+--------------------+----------------+---------------+-------------------+--------------------+-------------+--------------+-------+-----------+---------------+
only showing top 5 rows
Products sample:
+-----------+--------------------+----------------+---------------+--------+------+
|productCode|         productName| productCategory|quantityInStock|buyPrice|  MSRP|
+-----------+--------------------+----------------+---------------+--------+------+
|  PROD-0001|Re-engineered nex...| Office Supplies|          849.0|  122.26|189.53|
|  PROD-0002|Monitored mobile ...|            Toys|          729.0|  348.17|843.26|
|  PROD-0003|Exclusive even-ke...|          Sports|           NULL|  345.07|608.13|
|  PROD-0004|Managed 24hour ma...| Health & Beauty|          674.0|   348.4|714.26|
|  PROD-0005|Optimized respons...|Food & Beverages|          144.0|  233.33|408.23|
+-----------+--------------------+----------------+---------------+--------+------+
only showing top 5 rows
Orders sample:
+-----------+----------+------------+----------+--------------+-----------+-------------+
|orderNumber| orderDate|requiredDate|    status|customerNumber|totalAmount|paymentMethod|
+-----------+----------+------------+----------+--------------+-----------+-------------+
|          1|2024-10-25|  2024-11-03|Processing|           622|    7599.96|Bank Transfer|
|          2|2024-06-12|  2024-06-25| Delivered|           558|   14473.56|         Cash|
|          3|2025-04-25|  2025-05-09| Delivered|           678|   12501.77|   Debit Card|
|          4|2024-04-01|  2024-04-27|   Shipped|           948|     4849.8|         Cash|
|          5|2024-02-08|  2024-02-11|   Pending|           352|   14072.95|  Credit Card|
+-----------+----------+------------+----------+--------------+-----------+-------------+
only showing top 5 rows

Total number of customers :
1009
Total number of products :
104
Total number of orders :
5007
 ```
### Data quality checks
 ``` 
 number of nulls per column in cusomers DataFrame:
+--------------+------------+----------------+---------------+-----+------------+----+-----+-------+-----------+---------------+
|customerNumber|customerName|contactFirstName|contactLastName|phone|addressLine1|city|state|country|creditLimit|customerSegment|
+--------------+------------+----------------+---------------+-----+------------+----+-----+-------+-----------+---------------+
|0             |0           |0               |0              |23   |0           |0   |39   |0      |18         |0              |
+--------------+------------+----------------+---------------+-----+------------+----+-----+-------+-----------+---------------+

number of nulls per column in orders DataFrame:
+-----------+---------+------------+------+--------------+-----------+-------------+
|orderNumber|orderDate|requiredDate|status|customerNumber|totalAmount|paymentMethod|
+-----------+---------+------------+------+--------------+-----------+-------------+
|0          |0        |191         |58    |0             |100        |153          |
+-----------+---------+------------+------+--------------+-----------+-------------+

number of nulls per column in products DataFrame:
+-----------+-----------+---------------+---------------+--------+----+
|productCode|productName|productCategory|quantityInStock|buyPrice|MSRP|
+-----------+-----------+---------------+---------------+--------+----+
|0          |0          |1              |6              |4       |4   |
+-----------+-----------+---------------+---------------+--------+----+
```

### Exploratory analysis


``` 
=== CUSTOMERS BY SEGMENT ===
+---------------+-----+
|customerSegment|count|
+---------------+-----+
|     Government|  220|
|     Individual|  219|
|     Enterprise|  195|
| Small Business|  190|
|      Corporate|  185|
+---------------+-----+

=== Top 10 countries by customer count ===
+---------+-----+
|  country|count|
+---------+-----+
|    India|  119|
|      USA|  119|
|  Germany|  114|
|    Japan|  109|
|   Brazil|  108|
|Australia|   97|
|   France|   89|
|       UK|   89|
|   Canada|   84|
|    China|   81|
+---------+-----+

=== Orders by status ===
+----------+-----+
|    status|count|
+----------+-----+
|Processing| 1032|
|   Pending| 1014|
|   Shipped|  995|
| Delivered|  978|
| Cancelled|  930|
|      NULL|   58|
+----------+-----+

=== Orders by payment method ===
+-------------+-----+
|paymentMethod|count|
+-------------+-----+
|         NULL|  153|
|       PayPal|  911|
|         Cash|  951|
|  Credit Card|  963|
|   Debit Card|  986|
|Bank Transfer| 1043|
+-------------+-----+

=== Products by category  ===
+----------------+-----+
| productCategory|count|
+----------------+-----+
|          Sports|   15|
|            NULL|    1|
|     Electronics|    9|
|        Clothing|   11|
|   Home & Garden|    5|
|      Automotive|   10|
|           Books|   12|
| Office Supplies|   11|
| Health & Beauty|   14|
|Food & Beverages|   11|
|            Toys|    5|
+----------------+-----+

=== Order amount statistics  ===
+-----+-----+--------+-----------------+--------------------+
|count|  min|     max|          average|           total_sum|
+-----+-----+--------+-----------------+--------------------+
| 4907|21.35|22036.94|6379.865948644788|3.1306002209999975E7|
+-----+-----+--------+-----------------+--------------------+

=== Credit limit statistics by segment ===
+---------------+-----+------------------+----------+
|customerSegment|count|    average_credit|max_credit|
+---------------+-----+------------------+----------+
|     Government|  216|53250.857314814784|   99377.0|
|     Individual|  215| 49760.32679069768|  99716.81|
|      Corporate|  182| 49949.95989010989|  96229.13|
|     Enterprise|  192| 49070.25119791668|  99807.58|
| Small Business|  186|54943.168548387126|  99467.01|
+---------------+-----+------------------+----------+

=== Product price statistics ===
+------------+------------+------------------+--------+--------+------------------+
|min_buyPrice|max_buyPrice|      avg_buyPrice|min_MSRP|max_MSRP|          avg_MSRP|
+------------+------------+------------------+--------+--------+------------------+
|         7.2|      491.76|236.46090000000007|   12.48| 1148.92|437.13300000000004|
+------------+------------+------------------+--------+--------+------------------+

===  Summary report ===
+-------------------------+--------------------+
|Metric                   |Value               |
+-------------------------+--------------------+
|Total number of customers|1009.0              |
|Total number of products |104.0               |
|Total number of orders   |5007.0              |
|Total revenue            |3.1306002209999975E7|
|Average order value      |6379.865948644788   |
+-------------------------+--------------------+

```

# Business Questions with Spark
 ## Question 1 — Country with highest total credit limit
```  
=============Country with highest total credit limit =============
+-------+------------------+
|country|   sum_creditLimit|
+-------+------------------+
|  China|3655101.3200000003|
+-------+------------------+

```
## Question 2 — Most common order status
```  
================== Most common order status ====================
+------+-----+
|status|count|
+------+-----+
|  NULL|   58|
+------+-----+

```

## Question 3 — Product category with most stock
```  
============= Product category with most stock=========================
+----------------+---------------------+
| productCategory|total_quantityInStock|
+----------------+---------------------+
|            NULL|                783.0|
|   Home & Garden|               3195.0|
|     Electronics|               3248.0|
|            Toys|               3614.0|
|           Books|               4358.0|
| Office Supplies|               4527.0|
|          Sports|               4698.0|
|Food & Beverages|               5106.0|
|      Automotive|               5211.0|
|        Clothing|               5629.0|
| Health & Beauty|               6071.0|
+----------------+---------------------+
```
## Question 4 — Percentage of Enterprise customers
```  
Percentage of Enterprise customers: 19.33%

```

## Question 5 — Distribution of orders by month
```  

===============Distribution of orders by month========================
+-----+-----------+
|month|order_count|
+-----+-----------+
|    1|        398|
|    2|        385|
|    3|        442|
|    4|        423|
|    5|        413|
|    6|        433|
|    7|        414|
|    8|        400|
|    9|        398|
|   10|        444|
|   11|        445|
|   12|        412|
+-----+-----------+

```

# 

##  Null Values Detected

- Customers Table

Phone: 23 null values (2.3%)

State: 39 null values (3.9%)

Credit Limit: 18 null values (1.8%)



- Orders Table

Required Date: 191 null values (3.8%)

Status: 58 null values (1.2%)

Total Amount: 100 null values (2.0%)

Payment Method: 153 null values (3.1%)



- Products Table

Product Category: 1 null value (1.0%)

Quantity In Stock: 6 null values (5.8%)

Buy Price: 4 null values (3.8%)

MSRP: 4 null values (3.8%)