# Notebook: Setup_Synthetic_Data
from pyspark.sql.functions import col, struct
from datetime import datetime, timedelta
import random

# Configuracion de ruta en Volumes (Unity Catalog)
base_path = "/Volumes/main/default/ecommerce_data"

# Intentamos limpiar la ruta. En Serverless, asegurate de que el Volumen exista.
try:
    dbutils.fs.rm(base_path, True)
except Exception:
    pass

# 1. GENERAR PRODUCTOS (CSV)
products_data = [
    (101, "Laptop Pro", "Electronics", 1200.0),
    (102, "Smartphone X", "Electronics", 800.0),
    (103, "Coffee Maker", "Home", 50.0),
    (104, "Desk Chair", "Furniture", 150.0),
    (105, "Wireless Mouse", "Electronics", 25.0),
]
df_products = spark.createDataFrame(products_data, ["product_id", "name", "category", "price"])
df_products.write.mode("overwrite").option("header", "true").csv(f"{base_path}/products/")

# 2. GENERAR ORDENES (JSON)
orders_data = []
for i in range(1, 51):
    orders_data.append(
        {
            "order_id": i,
            "customer_id": random.randint(1, 10),
            "product_id": random.randint(101, 105),
            "quantity": random.randint(1, 3),
            "amount": float(random.uniform(20.0, 1500.0)),
            "order_date": (datetime.now() - timedelta(days=random.randint(0, 30))).strftime("%Y-%m-%d"),
        }
    )

# Datos basura para testear validaciones
orders_data.append({"order_id": None, "customer_id": 99, "amount": 100.0})
orders_data.append({"order_id": 999, "customer_id": 99, "amount": -10.0})

# Usamos spark.createDataFrame directamente sin 'sc'
df_orders = spark.createDataFrame(orders_data)
df_orders.write.mode("overwrite").json(f"{base_path}/orders/")

# 3. GENERAR CLIENTES CDC (JSON con schema)
customers_cdc = [
    {
        "operation": "INSERT",
        "timestamp": "2026-05-01 10:00:00",
        "data": {"id": 1, "name": "Juan Perez", "email": "juan@example.com", "segment": "VIP"},
    },
    {
        "operation": "INSERT",
        "timestamp": "2026-05-01 10:05:00",
        "data": {"id": 2, "name": "Maria Garcia", "email": "maria@example.com", "segment": "Regular"},
    },
    {
        "operation": "UPDATE",
        "timestamp": "2026-05-02 11:00:00",
        "data": {"id": 1, "name": "Juan Perez", "email": "juan_nuevo@example.com", "segment": "VIP Gold"},
    },
    {
        "operation": "DELETE",
        "timestamp": "2026-05-03 09:00:00",
        "data": {"id": 3, "name": "Old User", "email": "old@test.com", "segment": "Churn"},
    },
]

# Tambien eliminamos cualquier dependencia implicita de sc
df_cdc = spark.createDataFrame(customers_cdc)

# Estructuramos la columna 'data' para que coincida con el schema del pipeline DLT
df_cdc = df_cdc.withColumn(
    "data",
    struct(
        col("data.id").alias("id"),
        col("data.name").alias("name"),
        col("data.email").alias("email"),
        col("data.segment").alias("segment"),
    ),
).withColumn("timestamp", col("timestamp").cast("timestamp"))

df_cdc.write.mode("overwrite").json(f"{base_path}/customers_cdc/")

print(f"Datos generados exitosamente en {base_path}")
