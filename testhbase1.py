import os
os.environ['HADOOP_HOME'] = 'C:\\hadoop'
os.environ['PATH'] = os.environ['HADOOP_HOME'] + '\\bin;' + os.environ['PATH']
import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType
import datetime
from hbase.rest_client import HBaseRESTClient
from hbase.get import Get
from hbase.put import Put

def write_to_hbase_user_purchases1(cid, pid, quantity, review, GET, PUT):
    row_key = f"user_{cid}_product_{pid}"
    
    # Fetch existing data from HBase
    y = GET.get("user_purchases1", row_key)
    
    # Initialize default values
    value_int_q = 0
    value_int_r = 0
    value_int_o = 0
    value_int_latest = 0

    # Check if row exists (no error and has data)
    if 'error' not in y and 'row' in y and len(y['row']) > 0:
        cells = y['row'][0]['cell']
        if len(cells) >= 4:
            value_bytes_latest = cells[0]['$']
            value_bytes_o = cells[1]['$']
            value_bytes_q = cells[2]['$']
            value_bytes_r = cells[3]['$']
            
            value_int_r = int.from_bytes(value_bytes_r, byteorder='big')
            value_int_q = int.from_bytes(value_bytes_q, byteorder='big')
            value_int_o = int.from_bytes(value_bytes_o, byteorder='big')
            value_int_latest = int.from_bytes(value_bytes_latest, byteorder='big')
        print(f"[INFO]: Found existing data for {row_key}")
    else:
        print(f"[INFO]: Creating new row for {row_key}")

    # Update the values
    value_int_q += quantity
    value_int_r += review
    value_int_o += 1
    value_int_latest = review
    
    # Store updated data
    result = PUT.put('user_purchases1', row_key, {
        "details:latest": value_int_latest,
        "details:orders": value_int_o,
        "details:quantity": value_int_q,
        "details:review": value_int_r,
    })
    
    # Check if PUT failed (result will have 'error' key if it failed)
    if result and 'error' in result:
        print(f"[ERROR]: Failed to write {row_key}: {result['error']}")
    else:
        print(f"[SUCCESS]: Updated {row_key} - Orders: {value_int_o}, Qty: {value_int_q}, Review: {value_int_r}")

def write_to_order(GET, PUT):
    row_key = "tt"
    y = GET.get("orders", row_key)
    q = 0
    
    if 'error' not in y and 'row' in y and len(y['row']) > 0:
        cells = y['row'][0]['cell']
        if len(cells) >= 1:
            value_bytes_r = cells[0]['$']
            q = int.from_bytes(value_bytes_r, byteorder='big')
    
    result = PUT.put('orders', row_key, {"total:final": q + 1})
    
    if not result or 'error' not in result:
        print(f"[SUCCESS]: Total orders updated to {q + 1}")

def write_to_hbase_product_info1(pid, quantity_sold, current_time, GET, PUT):
    print(f"[DEBUG]: Writing to HBase for product {pid} at minute {current_time.minute}")
    row_key = f"product_{pid}"

    # Fetch existing data
    y = GET.get("product_info1", row_key)
    
    total_sales = 0
    current_quantity_sold = 0

    # Check if row exists
    if 'error' not in y and 'row' in y and len(y['row']) > 0:
        cells = y['row'][0]['cell']
        
        # Extract total sales
        for cell in cells:
            if cell['column'] == b'sales:total':
                total_sales_value = cell['$']
                total_sales = int.from_bytes(total_sales_value, byteorder='big')
                break

        # Extract quantity for current minute
        minute_col = f"sales:{current_time.minute}".encode('utf-8')
        for cell in cells:
            if cell['column'] == minute_col:
                value_bytes_q = cell['$']
                current_quantity_sold = int.from_bytes(value_bytes_q, byteorder='big')
                break

    # Update values
    total_sales += quantity_sold
    quantity_sold += current_quantity_sold

    print(f"[DEBUG]: Product {pid} - New qty: {quantity_sold}, Total: {total_sales}")

    # Store updated data
    result = PUT.put('product_info1', row_key, {
        f"sales:{current_time.minute}": quantity_sold,
        "sales:total": total_sales
    })
    
    if not result or 'error' not in result:
        print(f"[SUCCESS]: Updated product {pid}")

if __name__ == "__main__":
    spark = SparkSession \
        .builder \
        .appName("KafkaStructuredStreamingApp") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.3") \
        .master("local") \
        .getOrCreate()

    broker = "localhost:9092"
    topic = "demo"

    # HBase connector
    client = HBaseRESTClient(['http://localhost:8080'])
    get = Get(client)
    put = Put(client)

    kafkaDF = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", broker) \
        .option("subscribe", topic) \
        .load()

    schema = StructType([
        StructField("cid", IntegerType()),
        StructField("pid", IntegerType()),
        StructField("invoicenum", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("review", IntegerType())
    ])

    parsedDF = kafkaDF.selectExpr("CAST(value AS STRING)").select(
        F.from_json(F.col("value"), schema).alias("data")
    ).select("data.*")

    def process_batch(batch_df, batch_id):
        print(f"\n{'='*60}")
        print(f"[INFO]: Processing batch {batch_id}")
        print(f"{'='*60}")
        
        for row in batch_df.collect():
            cid = row.cid
            pid = row.pid
            quantity = row.quantity
            review = row.review
            
            print(f"\n[BATCH {batch_id}]: Processing Order - Customer: {cid}, Product: {pid}, Qty: {quantity}, Review: {review}")

            # Update user purchases
            write_to_hbase_user_purchases1(cid, pid, quantity, review, get, put)

            # Update product info
            current_time = datetime.datetime.now()
            write_to_hbase_product_info1(pid, quantity, current_time, get, put)

            # Update order count
            write_to_order(get, put)
            
            print(f"[BATCH {batch_id}]: Completed processing order")

    query = parsedDF.writeStream \
        .foreachBatch(process_batch) \
        .start()

    print("[INFO]: Streaming started. Waiting for data from Kafka...")
    query.awaitTermination()