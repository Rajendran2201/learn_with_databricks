- It is a data design pattern used to logically organize data in a lake house, with the goal of incrementally and progressively improving the structure and quality of data. 

![[Pasted image 20261224095155.png]]

- It consists of ==bronze (raw or staging), silver (processed or curated), and gold (enriched) layers== of data. 
	- **Bronze layer:** 
		- data ingested as is from source, incremental loads. 
		- no data transformations. 
		- serves as a historical archive of source
	- **Silver layer:** 
		- data is cleaned, merged and matched. 
		- provides an enterprise view of all the entities available. 
		- data is deduplicated and stored. 
	- **Gold layer:** 
		- data is highly refined and aggregated, containing data that powers analytics, machine learning and production applications. 
		- mostly organized in project specific databases
		- users should see low latency query performance. 
		- cleansing and other transformations are done outside of this layer. 
- ELT is followed in the lakehouse data engineering paradigm. 

## Working with the layers of data 

1. Create folders for the different layers of data 

![[Pasted image 20261224094402.png]]

2. Ingestion of data 

```python
path = "abfss://tg000gitrnadls@tg000gitrnadls.dfs.core.windows.net/ADBTraining/SourceFiles/Internet_Sales_*.csv"

df = spark.read.format("csv")\
	.option("header","true")\
	.option("inferSchema","true")\
	.load(path)
```

3. save the data into the bronze folder 

```python 
df.write.format("delta") \
  .mode("overwrite") \
.save("abfss://tg000gitrnadls@tg000gitrnadls.dfs.core.windows.net/Raj/Bronze/Sales")
```

**Note:** Use separate notebooks for each layer, when working in projects. 

4. Perform transformations on the data 

![[Pasted image 20261224100626.png]]

- convert sales_data into sales_month (2010-02-14 into 201002)

```python
from pyspark.sql.functions import date_format
  
df = df.withColumn("sales_month", date_format("sales_date", "yyyyMM"))
```

- read the customer data and save it inside the bronze folder 

![[Pasted image 20261224103111.png]]

- Create "FullName" column and store the customer data inside the silver folder 

![[Pasted image 20261224104045.png]]

- join the sales and customer data 

```python 
from pyspark.sql.functions import coalesce, lit
  
# Join sales_df with cust_df on customer_name = FullName (left join to keep all sales)
joined_df = sales_df.join(cust_df, sales_df.customer_name == cust_df.FullName, "left")
  
# Fill missing customer contact information with 'Not Available'
contact_columns = [c for c in cust_df.columns if c != "FullName"]
for col_name in contact_columns:
    joined_df = joined_df.withColumn(col_name, coalesce(col_name, lit("Not Available")))
  
joined_df.display()
```

- save the joined data into `Silver/Sales/`

```python 
# Save the data into the Silver folder
joined_df.write.format("delta") \
  .partitionBy("sales_month")\
  .mode("overwrite") \
  .save("abfss://tg000gitrnadls@tg000gitrnadls.dfs.core.windows.net/Raj/Silver/Sales")
```

- the final paths should be looking like this: 

![[Pasted image 20261224110444.png]]

5. Filter as per query and save in gold layer 

![[Pasted image 20261224115814.png]]

