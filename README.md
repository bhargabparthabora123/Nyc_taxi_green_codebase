# NYC Green Taxi Performance Analytics Pipeline

An end-to-end data engineering capstone project implementing a unified **Medallion Architecture** using **Microsoft Fabric**, **PySpark**, and **Power BI (Direct Lake)**. This pipeline processes historical urban transit data to deliver deep geographic and temporal route optimization analytics.

---

## 🏗️ Data Pipeline Architecture

The platform architecture follows the Medallion Data Design Pattern, establishing structural boundaries for data processing, refinement, and analytical modeling.

---

## 🟫 1. Bronze Layer (Ingestion & Profiling)

The data landing zone ingests raw Parquet telemetry streams directly from the NYC Taxi and Limousine Commission (TLC) source endpoints into an immutable storage format.

### Data Profiling Metrics
* **Total Records Ingested:** `76,513,115`
* **Data Integrity Verification:** The total Bronze layer row count matches the automated pipeline ingestion logs precisely.
* **Missing Telemetry Traces:** * `nullpulocationid`: `45,299,607` records
    * `nulldolocationid`: `45,299,607` records

---

## 🥈 2. Silver Layer (Data Cleansing & Transformation)

PySpark notebooks process the raw Bronze tables, applying corporate schema conventions, handling structural telemetry gaps, and filtering out instrumentation errors.

### Pre-Transformation Profiling
Prior to transformation, an auditing query was executed via the SQL Analytics Endpoint to profile raw structural anomalies:

```sql
SELECT 
    SUM(CASE WHEN lpepPickupDatetime IS NULL THEN 1 ELSE 0 END) AS Nulls_PickupTime,
    SUM(CASE WHEN lpepDropoffDatetime IS NULL THEN 1 ELSE 0 END) AS Nulls_DropoffTime,
    SUM(CASE WHEN puLocationId IS NULL THEN 1 ELSE 0 END) AS Nulls_PULocationID,
    SUM(CASE WHEN doLocationId IS NULL THEN 1 ELSE 0 END) AS Nulls_DOLocationID,
    SUM(CASE WHEN tripDistance IS NULL THEN 1 ELSE 0 END) AS Nulls_TripDistance,
    SUM(CASE WHEN fareAmount IS NULL THEN 1 ELSE 0 END) AS Nulls_FareAmount
FROM bhargab_bronze_trips;
```

## Core Cleansing Framework

The transformation pipeline executes a multi-stage refinement pattern:

### 1. Standardized Corporate `snake_case` Schema Enforcement
Re-mapping legacy camelCase fields to modern naming standards for consistent cross-platform querying.

### 2. Data Preservation & Referential Integrity
Wiping out over 45 Million records with null location markers would break downstream cash flow auditing. Gaps were mapped to system code `'264'` (Unknown).

### 3. Physical Boundary Validation
Filtering out hardware/meter anomalies where trip distance or fare amounts were less than or equal to zero.

## Applied Data Quality Constraints

To guarantee enterprise-grade reliability in the downstream model, four core data governance rules were applied:

### 1. Completeness
Null attributes in spatial keys were handled programmatically via imputation. This preserved transactional history and avoided artificial revenue or record deflation.

### 2. Uniqueness (Deduplication)
Rigorous deduplication routines identified and dropped redundant metadata blocks, ensuring each record represents a unique real-world transaction.

### 3. Chronological Validity
Business logic validation filters confirmed that journey drop-off timestamps strictly succeed their corresponding pickup timestamps, eliminating impossible temporal anomalies.

### 4. Dimension Generation
Extracted and materialized a standalone, standardized `bhargab_silver_date` dimension matrix to serve as the immutable chronological backbone of the enterprise Star Schema.

## 🥇 3. Gold Layer: Star Schema Dimensional Model

The Gold layer structures the refined data into an enterprise-grade **Star Schema** optimized for sub-second query performance using Power BI Direct Lake mode.

* **The Atomic Grain:** The data warehouse operates at a **transaction level grain**—where exactly one row inside the central fact table corresponds to one single, real-world taxi trip record.

### Schema Entity Mapping
* **Central Hub:** `gold_fact_trips`
* **Surrounding Lookup Dimensions:**
    * `bhargab_silver_date`: Marked explicitly as the official Date Table via `date_key`.
    * `gold_dim_pickup_zone`: Bound to `pu_location_id` via a 1-to-Many, Single Cross-Filter relationship.
    * `gold_dim_dropoff_zone`: Bound to `do_location_id` via a 1-to-Many, Single Cross-Filter relationship.

---

## 📊 4. Semantic Layer Architecture (DAX Measures)

The business intelligence layer implements six core analytical equations to calculate metrics on the dataset.

### 1. Total Gross Revenue
Aggregates the physical financial amounts across all rides.
```dax
Total Fare = SUM(gold_fact_trips[fare_amount])
```

### 2. Total Trips Volume
Evaluates absolute fleet utilization based on record counts.

```dax
Total Trips = COUNT(gold_fact_trips[fare_amount])

```

### 3. Average Commute Distance
Tracks driver travel baseline across the fleet

```dax
Avg Trip Distance = AVERAGE(gold_fact_trips[trip_distance])

```

### 4. Revenue Percentage Contribution
Dynamically evaluates relative sub-context revenue performance against the global population pool.

```dax
Fare % of Total = 
DIVIDE(
    [Total Fare], 
    CALCULATE([Total Fare], ALL(gold_fact_trips))
)
```

### 5. Month-over-Month (MoM) Financial Growth Rate
Calculates temporal performance pacing over shifting calendar cycles using time-intelligence.

```dax
Fare MoM Growth = 
VAR PreviousMonthFare = CALCULATE([Total Fare], DATEADD(bhargab_silver_date[date_key], -1, MONTH))
RETURN
DIVIDE([Total Fare] - PreviousMonthFare, PreviousMonthFare)
```

### 6. Dynamic Top 10 Regional Filter
A conditional logical flag used to isolate and rank high-volume geographic origin hubs.

```dax
Is Top 10 Pickup Zone = 
IF(
    RANKX(ALL(gold_dim_pickup_zone), [Total Trips], , DESC) <= 10, 
    1, 
    0
)
```
