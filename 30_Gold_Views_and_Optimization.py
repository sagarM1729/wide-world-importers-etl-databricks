# Databricks notebook source
# MAGIC %md
# MAGIC View 1: Sales Analysis - Joins fact_sale with all dimensions for Power BI

# COMMAND ----------

# View 1: Sales Analysis - Joins fact_sale with all dimensions for Power BI
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_sales_analysis AS
SELECT 
  -- Fact measures: Numerical values for aggregation [cite: 2025-01-14]
  f.sale_key, f.quantity, f.unit_price, f.tax_rate, f.total_excluding_tax, f.tax_amount, f.profit, f.total_including_tax,
  f.total_dry_items, f.total_chiller_items, f.description, f.package,
  
  -- Date info: Context for time-series analysis [cite: 2025-01-14]
  inv_d.date_value AS invoice_date, inv_d.calendar_year AS invoice_year, inv_d.month_name AS invoice_month_name,
  del_d.date_value AS delivery_date,
  
  -- Customer info: Slicers for customer-centric reporting [cite: 2025-01-14]
  c.customer AS customer_name, c.category AS customer_category, c.buying_group AS customer_buying_group,
  btc.customer AS bill_to_customer_name,
  
  -- Location info: Geographic granularity [cite: 2025-01-14]
  ct.city, ct.state_province, ct.country, ct.sales_territory,
  
  -- Product info: Slicers for inventory/brand analysis [cite: 2025-01-14]
  s.stock_item AS stock_item_name, s.color_name AS item_color, s.brand AS item_brand,
  
  -- Salesperson: Tracking individual performance [cite: 2025-01-14]
  e.employee AS salesperson_name
FROM wwi.gold.fact_sale f
INNER JOIN wwi.gold.dim_date inv_d ON f.invoice_date_key = inv_d.date_key
LEFT JOIN wwi.gold.dim_date del_d ON f.delivery_date_key = del_d.date_key
-- SCD Type 2 Safety: Join only with 'is_current = 1' to avoid double-counting [cite: 2025-09-20, 2025-01-14]
INNER JOIN wwi.gold.dim_city ct ON f.city_key = ct.city_key AND ct.is_current = 1
INNER JOIN wwi.gold.dim_customer c ON f.customer_key = c.customer_key AND c.is_current = 1
LEFT JOIN wwi.gold.dim_customer btc ON f.bill_to_customer_key = btc.customer_key AND btc.is_current = 1
INNER JOIN wwi.gold.dim_stock_item s ON f.stock_item_key = s.stock_item_key AND s.is_current = 1
INNER JOIN wwi.gold.dim_employee e ON f.salesperson_key = e.employee_key AND e.is_current = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC View 2: Order Analysis - Joins fact_order with dimensions

# COMMAND ----------

# View 2: Order Analysis - Specialized for tracking Pick Latency
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_order_analysis AS
SELECT 
  -- Grain: Defined at the Order Line level 
  f.order_key, f.wwi_order_id, f.wwi_order_line_id, f.total_excluding_tax, f.tax_amount, f.total_including_tax,
  -- Time tracking: Order vs Picked dates 
  od.date_value AS order_date, od.calendar_year AS order_year, od.month_name AS order_month_name,
  pd.date_value AS picked_date,
  -- Context dimensions 
  c.customer AS customer_name, c.category AS customer_category,
  ct.city, ct.state_province, ct.country,
  s.stock_item AS stock_item_name, s.brand AS item_brand,
  -- Double Join Logic: Aliasing 'dim_employee' for two different roles   
  sp.employee AS salesperson_name, 
  pk.employee AS picker_name
FROM wwi.gold.fact_order f
INNER JOIN wwi.gold.dim_date od ON f.order_date_key = od.date_key
LEFT JOIN wwi.gold.dim_date pd ON f.picked_date_key = pd.date_key
INNER JOIN wwi.gold.dim_customer c ON f.customer_key = c.customer_key AND c.is_current = 1
INNER JOIN wwi.gold.dim_stock_item s ON f.stock_item_key = s.stock_item_key AND s.is_current = 1
INNER JOIN wwi.gold.dim_city ct ON f.city_key = ct.city_key AND ct.is_current = 1
INNER JOIN wwi.gold.dim_employee sp ON f.salesperson_key = sp.employee_key AND sp.is_current = 1
LEFT JOIN wwi.gold.dim_employee pk ON f.picker_key = pk.employee_key AND pk.is_current = 1
""")

# COMMAND ----------

# MAGIC %md
# MAGIC View 3: Purchase Analysis - Supplier purchasing data

# COMMAND ----------

# View 3: Purchase Analysis - Consolidates supplier, stock, and date info for BI


spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_purchase_analysis AS
SELECT 
  -- Fact Measures: Operational metrics for supply chain tracking
  f.purchase_key, 
  f.wwi_purchase_order_id, 
  f.ordered_outers, 
  f.ordered_quantity, 
  f.received_outers, 
  f.package, 
  f.is_order_finalized,
  
  -- Date Attributes: Calendar context for temporal analysis
  d.date_value AS purchase_date, 
  d.calendar_year AS purchase_year, 
  d.month_name AS purchase_month_name,
  
  -- Supplier Attributes: Vendor details for procurement reporting
  sup.supplier_name, 
  sup.category AS supplier_category, 
  sup.payment_days,
  
  -- Stock Item Attributes: Product context for inventory management
  s.stock_item AS stock_item_name, 
  s.brand AS item_brand
  
FROM wwi.gold.fact_purchase f
-- Join with Date Dimension for reporting hierarchy
INNER JOIN wwi.gold.dim_date d ON f.date_key = d.date_key

-- Join with Supplier (SCD Type 2): Only link to the active record
INNER JOIN wwi.gold.dim_supplier sup 
  ON f.supplier_key = sup.supplier_key 
  AND sup.is_current = 1

-- Join with Stock Item (SCD Type 2): Ensure we use the latest product info
INNER JOIN wwi.gold.dim_stock_item s 
  ON f.stock_item_key = s.stock_item_key 
  AND s.is_current = 1
""")

print(" SUCCESS: Purchase Analysis View created with SCD-2 safety.")

# COMMAND ----------

# MAGIC %md
# MAGIC View 4: Movement Analysis - Inventory transactions

# COMMAND ----------

# View 4: Movement Analysis - Tracks every inventory change for auditing
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_movement_analysis AS
SELECT 
  -- Movement Identifiers and Quantities
  f.movement_key, f.wwi_stock_item_transaction_id, f.wwi_invoice_id, f.wwi_purchase_order_id, f.quantity,
  -- Time Context
  d.date_value AS transaction_date, d.calendar_year AS transaction_year, d.month_name AS transaction_month_name,
  -- Product Details
  s.stock_item AS stock_item_name, s.brand AS item_brand,
  -- External Entity Context (Left Joins ensure we don't lose rows) 
  c.customer AS customer_name,
  sup.supplier_name,
  -- Reason for Movement
  tt.transaction_type
FROM wwi.gold.fact_movement f
INNER JOIN wwi.gold.dim_date d ON f.date_key = d.date_key
-- Ensure only current versions of dimensions are used 
INNER JOIN wwi.gold.dim_stock_item s ON f.stock_item_key = s.stock_item_key AND s.is_current = 1
LEFT JOIN wwi.gold.dim_customer c ON f.customer_key = c.customer_key AND c.is_current = 1
LEFT JOIN wwi.gold.dim_supplier sup ON f.supplier_key = sup.supplier_key AND sup.is_current = 1
INNER JOIN wwi.gold.dim_transaction_type tt ON f.transaction_type_key = tt.transaction_type_key AND tt.is_current = 1
""")



# COMMAND ----------

# MAGIC %md
# MAGIC View 5: Stock Holding - Current inventory levels with reorder alerts

# COMMAND ----------

# View 5: Stock Holding Analysis - Provides real-time inventory status and alerts 
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_stock_holding_analysis AS
SELECT 
  -- Physical Inventory Details 
  f.stock_holding_key, f.quantity_on_hand, f.bin_location, 
  f.last_stocktake_quantity, f.last_cost_price,
  
  -- Thresholds for replenishment 
  f.reorder_level, f.target_stock_level,
  
  -- Logic to drive warehouse alerts 
  CASE 
    WHEN f.quantity_on_hand <= f.reorder_level THEN 'Reorder Required'
    WHEN f.quantity_on_hand < f.target_stock_level THEN 'Below Target'
    ELSE 'Adequate'
  END AS stock_status,
  
  -- Product attributes for reporting 
  s.stock_item AS stock_item_name, s.brand AS item_brand
  
FROM wwi.gold.fact_stock_holding f
-- Join to Dimension ensuring we only use the active record 
INNER JOIN wwi.gold.dim_stock_item s 
  ON f.stock_item_key = s.stock_item_key 
  AND s.is_current = 1
""")


# COMMAND ----------

# MAGIC %md
# MAGIC View 6: Transaction Analysis - Financial transactions (customer & supplier)
# MAGIC

# COMMAND ----------

# View 6: Transaction Analysis - Centralized financial reporting for Customers and Suppliers 
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_transaction_analysis AS
SELECT 
  -- Key Identifiers and Status
  f.transaction_key, 
  f.wwi_transaction_id,  -- Unified transaction ID (not separate customer/supplier IDs)
  f.wwi_invoice_id,
  f.wwi_purchase_order_id,
  f.supplier_invoice_number,
  f.is_finalized,
  
  -- Financial Amounts: Tracking the money 
  f.total_excluding_tax, f.tax_amount, f.total_including_tax, f.outstanding_balance,
  
  -- Temporal Context
  d.date_value AS transaction_date, d.calendar_year AS transaction_year, d.month_name AS transaction_month_name,
  
  -- Entities: Using LEFT JOIN because a transaction is either Customer OR Supplier 
  c.customer AS customer_name, 
  btc.customer AS bill_to_customer_name, -- Handles corporate billing hierarchy
  sup.supplier_name, 
  
  -- Classification
  tt.transaction_type, 
  pm.payment_method
  
FROM wwi.gold.fact_transaction f
INNER JOIN wwi.gold.dim_date d ON f.transaction_date_key = d.date_key
-- SCD Type 2 Safety: Always filter for current records
LEFT JOIN wwi.gold.dim_customer c ON f.customer_key = c.customer_key AND c.is_current = 1
LEFT JOIN wwi.gold.dim_customer btc ON f.bill_to_customer_key = btc.customer_key AND btc.is_current = 1
LEFT JOIN wwi.gold.dim_supplier sup ON f.supplier_key = sup.supplier_key AND sup.is_current = 1
LEFT JOIN wwi.gold.dim_transaction_type tt ON f.transaction_type_key = tt.transaction_type_key AND tt.is_current = 1
LEFT JOIN wwi.gold.dim_payment_method pm ON f.payment_method_key = pm.payment_method_key AND pm.is_current = 1
""")

print(" SUCCESS: Transaction Analysis View is ready for the Finance Team.")

# COMMAND ----------

# MAGIC %md
# MAGIC View 7: Sales Summary Dashboard - Aggregated KPIs with profit margins
# MAGIC

# COMMAND ----------

# DBTITLE 1,View 7: Sales Summary Dashboard - High-level KPIs for Executive Reporting
# View 7: Sales Summary Dashboard - High-level KPIs for Executive Reporting 
spark.sql("""
CREATE OR REPLACE VIEW wwi.gold.vw_sales_summary_dashboard AS
SELECT 
  -- Time Granularity
  calendar_year, calendar_quarter, business_month, level,
  
  -- Pre-aggregated Metrics from Rollup Table 
  total_quantity_sold, total_sales, total_profit, 
  number_of_orders, number_of_customers, avg_order_value, 
  
  -- Derived KPIs: Precision-focused financial ratios 
  -- NULLIF prevents 'division by zero' crashes if a time period has no data 
  ROUND(total_profit / NULLIF(total_sales, 0) * 100, 2) AS profit_margin_pct,
  ROUND(total_sales / NULLIF(number_of_customers, 0), 2) AS revenue_per_customer
  
FROM wwi.gold.sales_summary_rollup
""")

print(" SUCCESS: Sales Summary Dashboard View is live. Data is ready for Power BI!")

# COMMAND ----------

# MAGIC %md
# MAGIC Optimize Dimension Tables - Compacts files & indexes frequently filtered columns
# MAGIC

# COMMAND ----------

# Task 30.2: Dimension Table Performance Tuning 
# We use OPTIMIZE to compact small files and ZORDER to index columns 
# frequently used in JOINs and WHERE clauses 

# Cluster cities by ID and Country for faster geographic lookups
spark.sql("OPTIMIZE wwi.gold.dim_city ZORDER BY (wwi_city_id, country)")

# Cluster customers by ID and SCD-2 status to speed up 'is_current' filters 
spark.sql("OPTIMIZE wwi.gold.dim_customer ZORDER BY (wwi_customer_id, is_current)")

# Speed up time-series analysis by ZORDERing dates
spark.sql("OPTIMIZE wwi.gold.dim_date ZORDER BY (date_key, calendar_year)")

# Optimize employee lookups (Salesperson/Picker performance) 
spark.sql("OPTIMIZE wwi.gold.dim_employee ZORDER BY (wwi_employee_id, is_current)")

# General compaction for smaller lookup tables
spark.sql("OPTIMIZE wwi.gold.dim_payment_method ZORDER BY (wwi_payment_method_id)")
spark.sql("OPTIMIZE wwi.gold.dim_stock_item ZORDER BY (wwi_stock_item_id, is_current)")
spark.sql("OPTIMIZE wwi.gold.dim_supplier ZORDER BY (wwi_supplier_id, is_current)")
spark.sql("OPTIMIZE wwi.gold.dim_transaction_type ZORDER BY (wwi_transaction_type_id)")

print(" SUCCESS: All Dimension tables have been optimized and ZORDERed for maximum speed.")

# COMMAND ----------

# MAGIC %md
# MAGIC Optimize Fact Tables - ZORDER by date + most common join keys for fast queries
# MAGIC

# COMMAND ----------

# Task 30.3: Fact Table Performance Optimization [cite: 2025-01-14]
# We optimize the largest tables in the Gold layer to ensure sub-second 
# dashboard response times 

# fact_sale: ZORDER by Date and Customer (the most frequent filters)
spark.sql("OPTIMIZE wwi.gold.fact_sale ZORDER BY (invoice_date_key, customer_key)")

# fact_order: Optimizing for sales pipeline analysis
spark.sql("OPTIMIZE wwi.gold.fact_order ZORDER BY (order_date_key, customer_key)")

# fact_purchase: Optimizing for supplier reliability tracking
spark.sql("OPTIMIZE wwi.gold.fact_purchase ZORDER BY (date_key, supplier_key)")

# fact_movement: Optimizing for inventory audit trails
spark.sql("OPTIMIZE wwi.gold.fact_movement ZORDER BY (date_key, stock_item_key)")

# fact_stock_holding: Since there is no date, we cluster by product [cite: 2025-01-14]
spark.sql("OPTIMIZE wwi.gold.fact_stock_holding ZORDER BY (stock_item_key)")

# fact_transaction: Optimizing for financial period reporting
spark.sql("OPTIMIZE wwi.gold.fact_transaction ZORDER BY (transaction_date_key)")

print(" SUCCESS: 6 Fact tables optimized. Your Gold Layer is now production-ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC Optimize Aggregates - Index by year + level for dashboard filters
# MAGIC

# COMMAND ----------

# Task 30.4: Aggregated Summary Optimization 
# This table is the "Single Source of Truth" for executive reporting 

# ZORDERing by Year and Level is critical because these are the primary
# dimensions used for dashboard filtering and drill-downs.
spark.sql("""
  OPTIMIZE wwi.gold.sales_summary_rollup 
  ZORDER BY (calendar_year, level)
""")

print(" SUCCESS: sales_summary_rollup is optimized. Executive dashboards will now load instantly.")