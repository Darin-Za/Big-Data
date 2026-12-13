# Taiwan Air Quality — End-to-End Big Data Pipeline

**Course project:** Spark SQL · Spark ML · Spark Structured Streaming  
**Dataset:** [Taiwan Air Quality Data (2016–2024) on Kaggle](https://www.kaggle.com/datasets/taweilo/taiwan-air-quality-data-20162024)  
**Repository:** https://github.com/Darin-Za/Big-Data

## Project status and scope

The teaching assistants cancelled the Apache Airflow task. Accordingly, this submission implements the remaining three technical components as **one connected pipeline**:

1. Spark SQL batch processing
2. Spark ML model training and evaluation
3. Spark Structured Streaming with model inference

Airflow is intentionally excluded; it is not a missing deliverable under the updated instructions.

## Pipeline architecture

```text
Kaggle Taiwan Air Quality Dataset (2016–2024)
                    |
                    v
       00_Data_Cleaning.ipynb
                    |
                    v
       Cleaned historical CSV
          /                 \
         v                   v
01_Batch_Processing_     Model artifact
    And_ML.ipynb             |
         |                   v
         |          02_Structured_Streaming.ipynb
         |                   |
         v                   v
 Batch SQL analysis    Simulated event micro-batches
 and model evaluation  + AQI predictions + summaries
          \                 /
           v               v
          03_Project_Validation.ipynb
```

## Dataset download

The raw dataset is **not committed to this Git repository**. Download it from Kaggle:

https://www.kaggle.com/datasets/taweilo/taiwan-air-quality-data-20162024

After downloading, place the ZIP file in the repository root and name it exactly:

```text
archive (16).zip
```

Alternatively, extract the archive and place the CSV at:

```text
data/raw/air_quality.csv
```

The cleaning notebook checks for the extracted CSV first and otherwise extracts it from the ZIP archive. Do not commit the raw ZIP or generated cleaned CSV.

## Repository contents

| File / folder | Purpose |
|---|---|
| `00_Data_Cleaning.ipynb` | Data profiling, validation, cleaning, imputation, outlier treatment and cleaned CSV export |
| `01_Batch_Processing_And_ML.ipynb` | Spark SQL analysis, model training, comparison, tuning, evaluation and model export |
| `02_Structured_Streaming.ipynb` | Simulated file-stream micro-batches, validation, saved-model inference and daily county summaries |
| `03_Project_Validation.ipynb` | End-to-end consistency and output checks |
| `docs/spark-ui/` | Spark UI screenshots captured during execution |
| `requirements.txt` | Python dependencies |
| `.gitignore` | Excludes raw data, generated outputs, models and temporary files |

## Environment

The notebooks were developed and executed on Windows with:

- Python 3.12
- JDK 21 (a working `javac` is required by the Windows streaming setup)
- PySpark 4.3.0
- Scala 2.13.18 (Spark runtime)
- XGBoost 2.x/3.x
- Pandas 2.x

Install the Python packages:

```bash
pip install -r requirements.txt
```

Set `JAVA_HOME` to the installed JDK 21 directory before starting Jupyter. The notebooks currently contain the original development JDK path; if your JDK is installed elsewhere, update `JAVA_PATH` in the Spark setup cells in notebooks 00, 01 and 02.

Open Jupyter from the repository root so `Path.cwd()` resolves project-relative folders correctly.

## Run order

Run the notebooks in this exact order:

1. Download the Kaggle dataset and place the ZIP or extracted CSV as described above.
2. Run every cell in `00_Data_Cleaning.ipynb`.
3. Restart the Jupyter kernel.
4. Run every cell in `01_Batch_Processing_And_ML.ipynb`.
5. Restart the Jupyter kernel.
6. Run every cell in `02_Structured_Streaming.ipynb`.
7. Wait until the streaming publisher and query report that all available micro-batches have been processed.
8. Run `03_Project_Validation.ipynb` after the latest completed streaming run.

The batch notebook creates the model artifact consumed by the streaming notebook. The validation notebook selects the most recently modified completed streaming run and resolves generated artifacts relative to the current repository checkout.

## Data cleaning — saved execution

The recorded cleaning run processed:

| Measure | Result |
|---|---:|
| Original records | 5,882,208 |
| Records removed due to missing/invalid AQI | 50,411 |
| Exact duplicate records removed | 5,851 |
| Negative numeric values handled | 39,325 |
| Numeric missing values after imputation | 0 |
| Numeric values capped by IQR winsorization | 3,956,142 |
| Final cleaned records | 5,825,946 |

The cleaning workflow also parses event timestamps, derives date/time fields and creates station identifiers. Logical duplicate groups are reported separately from exact duplicate rows; they are not silently treated as exact duplicates.

These values describe the saved run, not a guarantee that every rerun will produce identical counts if the source data or code changes.

## Batch processing — Spark SQL

The batch notebook uses the cleaned historical dataset to analyze:

- AQI trends by year and month
- Hourly AQI patterns
- Differences between counties and monitoring stations
- AQI status distribution
- Relationships between AQI and pollutant measurements

Analysis outputs are written under `outputs/batch/`.

## Machine learning — Spark ML

**Problem:** estimate the AQI of an observation from its pollutant measurements.

The notebook compares Linear Regression, Random Forest and XGBoost, performs feature preparation and tuning, evaluates the models and exports the selected model for reuse by Structured Streaming.

Recorded test-set results:

| Metric | Result |
|---|---:|
| Selected model | XGBoost |
| RMSE | 10.352973 |
| MAE | 6.932138 |
| R² | 0.879086 |

**Important limitation:** the current experiment uses a random train/test split, not a chronological split. Therefore, describe this task as AQI estimation, not future-time forecasting.

The model artifact is generated under `models/`. The streaming notebook loads and applies the saved model.

## Structured Streaming

The source dataset is historical. The project simulates incoming events by publishing chronological CSV files as micro-batches to a Spark file stream. This is **simulated real-time processing**, not a live sensor feed or Kafka integration.

The recorded completed run processed:

| Measure | Result |
|---|---:|
| Input records | 5,825,946 |
| Prepared micro-batches | 583 |
| Processed micro-batches | 583 |
| Predicted records | 5,825,946 |
| Rejected records | 0 |
| Daily county groups | 62,285 |
| Streaming prediction MAE | 6.925166 |
| Streaming prediction RMSE | 10.331094 |

Streaming outputs include batch audit files, prediction audit files and daily county summaries under `outputs/streaming/run_<run_id>/`.

## End-to-end validation

The saved validation execution reported:

- 23 checks passed
- 0 checks failed

The checks cover cleaning quality, generated files, model-artifact reuse, batch/stream row reconciliation, micro-batch reconciliation and prediction coverage.

Run the validation notebook again after your latest streaming run. The recorded validation output in a notebook is historical evidence; rerunning regenerates the checks for the current local outputs.

## Spark UI demonstration

While a Spark application is running, open:

```text
http://localhost:4040
```

Explain these tabs during the demonstration:

- **Jobs:** submitted and completed Spark jobs.
- **Stages:** stage execution, task progress and shuffle activity.
- **Executors:** task counts, memory, cores, input and shuffle metrics.
- **Storage:** cached RDD/DataFrame partitions and memory use.
- **Environment:** Java, Scala, Spark and configuration details.
- **SQL / DataFrame:** query execution status and duration.
- **Structured Streaming:** active queries, batch progress and input/processing rates.

Capture screenshots before stopping each Spark application. The UI becomes unavailable after that application stops. Screenshots in `docs/spark-ui/` are point-in-time evidence and should not be described as live metrics.

## Important notes for a clean GitHub submission

- Do not commit `archive (16).zip`, `data/raw/air_quality.csv`, or `data/processed/cleaned_air_quality.csv`.
- Do not commit generated model files, streaming checkpoints, temporary micro-batch files or full output directories unless explicitly requested by the instructor.
- Keep `docs/spark-ui/` screenshots, all four notebooks, `README.md`, `requirements.txt` and `.gitignore`.
- The `.gitkeep` files preserve empty output/data/model folders in Git; generated content remains ignored.
- Ensure all three team members can explain the complete workflow, including how the batch-trained model is reused in streaming.

## Team participation

All three team members should understand and be able to explain the entire pipeline:

1. Data profiling, cleaning and quality checks.
2. Spark SQL batch analysis.
3. ML feature preparation, model training, tuning and evaluation.
4. Structured Streaming micro-batches and model inference.
5. Pipeline validation and Spark UI monitoring.

