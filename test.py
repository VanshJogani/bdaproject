from hbase.rest_client import HBaseRESTClient
from hbase.put import Put
from hbase.get import Get
from hbase.admin import HBaseAdmin

# Test connection
print("Testing HBase connection...")
client = HBaseRESTClient(['http://localhost:8080'])

# Test admin operations
admin = HBaseAdmin(client)
try:
    tables = admin.list_tables()
    print(f"Tables found: {tables}")
except Exception as e:
    print(f"ERROR listing tables: {e}")

# Test PUT
put = Put(client)
try:
    result = put.put('user_purchases1', 'test_row', {'details:quantity': 1})
    print(f"PUT result: {result}")
except Exception as e:
    print(f"ERROR on PUT: {e}")

# Test GET
get = Get(client)
try:
    result = get.get('user_purchases1', 'test_row')
    print(f"GET result: {result}")
except Exception as e:
    print(f"ERROR on GET: {e}")