# NYC Taxi Trip Data Pipeline

## Overview
A scalable PySpark data processing pipeline that analyses NYC Yellow and Green
Taxi trip data across dataset sizes ranging from 2.9M to 132M records. The
pipeline cleans, enriches, and aggregates trip data to identify the top-performing
taxi zones by trip volume, passenger volume, and unit profitability.

## Pipeline Stages

1. **Task 1.1 - Data Cleaning:** Removes invalid trips where distance is zero
   or both passenger count and total amount are zero.
2. **Task 1.2 - Outlier Removal:** Applies modified Z-score method using
   `percentile_approx` to remove statistical outliers from `total_amount`
   and `trip_distance` columns.
3. **Task 2.1 - Zone Enrichment:** Joins trip data with NYC zone lookup table
   using broadcast joins to resolve pickup/dropoff location IDs to zone names.
4. **Task 2.2 - Unit Profitability:** Computes `unit_profitability = total_amount
   / trip_distance` safely using `try_divide()`.
5. **Task 3.1 - Zone Graph:** Aggregates trip data into a zone-to-zone graph
   with average unit profit, trip count, and total passengers per route.
6. **Task 3.2 - Top-10 Rankings:** Ranks zones by trip volume, profitability,
   and passenger volume.

## Key Optimisations
- **Broadcast joins** for small zone lookup table to eliminate shuffle overhead
- **Single-pass filtering** combining all conditions in one `.filter()` call
- **Minimal dataset scans** in outlier removal (3 passes total)
- **`try_divide()`** for null-safe division without conditional expressions
- **`count('*')`** instead of `count(column)` to correctly count all rows
- **Early column pruning** with `.select()` to reduce data carried downstream
- **`.cache()`** on intermediate zone DataFrames reused across multiple queries

## Dataset
NYC Taxi Trip dataset
Sizes range from S (2.9M rows, ~1 month) to XXL (132M rows, ~3 years).
All files stored in Parquet format on Google Drive, accessed via Google Colab.

## Tech Stack
- Python 3
- PySpark (pyspark.sql API)
- Google Colab + Google Drive
- Apache Spark (local[*] mode, 8GB driver/executor memory)

## How to Run
1. Mount Google Drive in Colab and ensure data files are in
   `/content/drive/MyDrive/CSC8101_Data/`
2. Run all setup cells to initialise SparkSession and load zone data
3. Run all task function cells in order
4. Use the timing cell to record execution times:

   ```python
   import time
   sizes = ['S', 'M', 'L', 'XL', 'XXL']
   for size in sizes:
       trips = init_trips(size)
       for with_task_12 in [True, False]:
           start = time.time()
           results = pipeline(trips, with_task_12=with_task_12)
           for df in results:
               df.collect()
           print(f"SIZE={size}, WITH_TASK_12={with_task_12}: {time.time()-start:.2f}s")
