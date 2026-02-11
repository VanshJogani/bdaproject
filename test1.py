from hbase.rest_client import HBaseRESTClient
import requests

client = HBaseRESTClient(['http://localhost:8080'])

# Create table using REST API
def create_table(table_name, column_family):
    url = f'http://localhost:8080/{table_name}/schema'
    headers = {'Content-Type': 'application/json'}
    data = {
        "name": table_name,
        "ColumnSchema": [{"name": column_family}]
    }
    response = requests.put(url, json=data, headers=headers)
    print(f"Created {table_name}: {response.status_code}")

# Create all tables
create_table('user_purchases1', 'details')
create_table('product_info1', 'sales')
create_table('orders', 'total')