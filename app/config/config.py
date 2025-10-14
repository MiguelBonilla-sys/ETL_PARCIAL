"""
Configuración central del proyecto ETL
"""
import os
from pathlib import Path
from datetime import datetime

# Paths
BASE_DIR = Path(__file__).parent.parent.parent
DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
OUTPUTS_DIR = DATA_DIR / "outputs"
LOGS_DIR = DATA_DIR / "logs"
CHARTS_DIR = BASE_DIR / "app" / "Visualize" / "charts"

# Ensure directories exist
for directory in [DATA_DIR, RAW_DATA_DIR, PROCESSED_DATA_DIR, OUTPUTS_DIR, LOGS_DIR, CHARTS_DIR]:
    directory.mkdir(parents=True, exist_ok=True)

# Data Configuration
DATA_CONFIG = {
    "input_file": "stock_senti_analysis.csv",
    "date_column": "Date",
    "label_column": "Label",
    "news_columns": [f"Top{i}" for i in range(1, 26)],
    "null_columns": ["Top23", "Top24", "Top25"],
    "encoding": "utf-8",
    "date_format": "%Y-%m-%d"
}

# Spark Configuration (Optimized with AQE and caching)
SPARK_CONFIG = {
    "app_name": "DowJones_Sentiment_ETL",
    "master": "local[*]",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.localShuffleReader.enabled": "true",
    "spark.sql.execution.arrow.pyspark.enabled": "true",
    "spark.sql.shuffle.partitions": "200",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
    "spark.driver.memory": "4g",
    "spark.executor.memory": "4g",
    "spark.driver.maxResultSize": "2g",
    "spark.default.parallelism": "8",
    "spark.sql.legacy.timeParserPolicy": "LEGACY"
}

# Output Configuration
OUTPUT_CONFIG = {
    "parquet_compression": "snappy",
    "csv_separator": ",",
    "sqlite_db": "sentiment_analysis.db",
    "table_name": "dow_jones_sentiment"
}

# Visualization Configuration
VIZ_CONFIG = {
    "figure_size": (12, 8),
    "dpi": 100,
    "style": "seaborn-v0_8-darkgrid",
    "color_palette": "viridis",
    "save_format": "png"
}

# Logging Configuration
LOG_CONFIG = {
    "level": "INFO",
    "format": "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    "date_format": "%Y-%m-%d %H:%M:%S",
    "log_file": LOGS_DIR / f"etl_pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log",
    "console_output": True,
    "file_output": True
}
