import dlt
from pyspark.sql.functions import *

# =============================================================================
# 0. CONFIGURACIÓN DINÁMICA
# =============================================================================
# Estas variables deben estar definidas en la pestaña 'Configuration' del Pipeline
source_path = spark.conf.get("source_path", "/Volumes/main/default/ecommerce_data")
environment = spark.conf.get("environment", "dev")

# =============================================================================
# 1. CAPA BRONZE (Ingesta Cruda)
# =============================================================================

@dlt.table(comment="Órdenes raw desde archivos JSON usando Auto Loader")
def bronze_orders():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{source_path}/orders/")
    )


@dlt.table(comment="Catálogo de productos desde CSV")
def bronze_products():
    # Los CSV usualmente son batch, por eso no usamos readStream aquí
    return spark.read.format("csv").option("header", "true").load(f"{source_path}/products/")


@dlt.table(comment="Eventos CDC de clientes para SCD Type 1")
def bronze_cdc_customers():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        # El schema debe coincidir con los datos sintéticos que generamos
        .schema("operation STRING, timestamp TIMESTAMP, data STRUCT<id:LONG,name:STRING,email:STRING,segment:STRING>")
        .load(f"{source_path}/customers_cdc/")
    )


@dlt.view(comment="Aplanamiento del struct 'data' para poder procesar el CDC")
def silver_cdc_customers_prepared():
    return dlt.read_stream("bronze_cdc_customers").select(
        "operation",
        "timestamp",
        col("data.id").alias("customer_id"),  # Sacamos el ID afuera
        col("data.name").alias("name"),        # Sacamos el Name afuera
        col("data.email").alias("email"),      # Sacamos el Email afuera
        col("data.segment").alias("segment")   # Sacamos el Segment afuera
    )


# =============================================================================
# 2. CAPA SILVER (Limpieza y Calidad)
# =============================================================================

@dlt.table(comment="Órdenes validadas y tipadas")
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_amount", "amount > 0")
def silver_orders():
    return dlt.read_stream("bronze_orders").select(
        col("order_id").cast("long"),
        col("customer_id").cast("long"),
        col("product_id").cast("long"),
        col("quantity").cast("int"),
        col("amount").cast("double"),
        col("order_date").cast("date")
    )


@dlt.table(comment="Órdenes que fallaron las reglas de calidad (Quarantine)")
def quarantine_orders():
    return (
        dlt.read_stream("bronze_orders")
        .filter("order_id IS NULL OR amount <= 0")
    )


# --- Manejo de CDC para Clientes ---
dlt.create_streaming_table("customers_current")

dlt.apply_changes(
    target="customers_current",
    source="silver_cdc_customers_prepared",  # <--- Ahora apunta a la vista
    keys=["customer_id"],  # <--- Sin el "data."
    sequence_by="timestamp",
    apply_as_deletes=expr("operation = 'DELETE'"),
    column_list=["customer_id", "name", "email", "segment"]  # <--- Sin el "data."
)

# =============================================================================
# 3. CAPA GOLD (Negocio y Agregados)
# =============================================================================


@dlt.table(comment="Métricas de ventas diarias para el negocio")
def gold_daily_sales():
    return (
        dlt.read("silver_orders")
        .groupBy("order_date")
        .agg(
            sum("amount").alias("total_revenue"),
            count("*").alias("total_orders"),
            avg("amount").alias("avg_order_value")
        )
    )


@dlt.table(comment="Vista unificada 360 del cliente")
def gold_customer_360():
    orders = dlt.read("silver_orders")
    customers = dlt.read("customers_current")

    customer_metrics = orders.groupBy("customer_id").agg(
        count("*").alias("total_orders"),
        sum("amount").alias("lifetime_value"),
        max("order_date").alias("last_order_date")
    )

    return customers.join(customer_metrics, "customer_id", "left")
