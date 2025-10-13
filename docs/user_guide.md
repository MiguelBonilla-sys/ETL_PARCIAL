# User Guide - Dow Jones Sentiment Analysis ETL Pipeline

## Table of Contents

1. [Installation](#installation)
2. [Quick Start](#quick-start)
3. [Configuration](#configuration)
4. [Usage](#usage)
5. [Output Files](#output-files)
6. [Troubleshooting](#troubleshooting)
7. [FAQ](#faq)

## Installation

### Prerequisites

- Python 3.8+
- Java JDK 8 or 11 (for PySpark)
- 4GB+ RAM recommended

### Step 1: Clone Repository

```bash
git clone https://github.com/yourusername/etl-dow-jones.git
cd etl-dow-jones
```

### Step 2: Create Virtual Environment

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# Linux/Mac
source venv/bin/activate
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Verify Installation

```bash
python -c "from pyspark.sql import SparkSession; print('PySpark OK')"
```

## Quick Start

### 1. Prepare Data

Place your CSV file in `data/raw/`:

```bash
cp stock_senti_analysis.csv data/raw/
```

### 2. Run Pipeline

```bash
python main.py
```

### 3. Check Results

Results will be in:
- `data/processed/` - Parquet and CSV files
- `data/outputs/` - SQLite database and JSON
- `app/Visualize/charts/` - Visualizations

## Configuration

### Main Configuration (`app/config/config.py`)

```python
# Data Configuration
DATA_CONFIG = {
    "input_file": "stock_senti_analysis.csv",
    "date_column": "Date",
    "label_column": "Label",
    "encoding": "utf-8"
}

# Spark Configuration
SPARK_CONFIG = {
    "spark.driver.memory": "4g",
    "spark.executor.memory": "4g"
}
```

### Adjusting Memory

For larger datasets, increase memory:

```python
SPARK_CONFIG = {
    "spark.driver.memory": "8g",
    "spark.executor.memory": "8g"
}
```

## Usage

### Basic Usage

```bash
python main.py
```

### Running Tests

```bash
# All tests
pytest

# Unit tests only
pytest tests/unit/

# Integration tests
pytest tests/integration/

# With coverage
pytest --cov=app tests/
```

### Using Individual Modules

#### Extract Data

```python
from app.Extract.extract import DataExtractor
from app.config.spark_config import SparkSessionManager

spark = SparkSessionManager.get_session()
extractor = DataExtractor(spark)
df = extractor.extract_csv("data/raw/stock_senti_analysis.csv")
```

#### Transform Data

```python
from app.Transform.transform import DataTransformer

transformer = DataTransformer(df)
df_transformed = transformer.transform()
```

#### Load Data

```python
from app.Load.loader import DataLoader

loader = DataLoader(df_transformed)
paths = loader.save_all_formats()
```

#### Generate Visualizations

```python
from app.Visualize.visualizer import SentimentVisualizer

visualizer = SentimentVisualizer()
charts = visualizer.generate_all_visualizations()
```

## Output Files

### 1. Processed Data

**Location**: `data/processed/`

- `sentiment_analysis.parquet/` - Compressed Parquet format
- `sentiment_analysis.csv/` - CSV format

### 2. Database

**Location**: `data/outputs/`

- `sentiment_analysis.db` - SQLite database
- Table: `dow_jones_sentiment`

**Query Example**:

```sql
SELECT Date, sentiment, COUNT(*) as count
FROM dow_jones_sentiment
GROUP BY Date, sentiment
ORDER BY Date;
```

### 3. Visualizations

**Location**: `app/Visualize/charts/`

- `sentiment_distribution.png` - Sentiment distribution analysis
- `temporal_analysis.png` - Time-based patterns
- `word_clouds.png` - Word frequency by sentiment
- `news_correlation.png` - Feature correlations
- `interactive_dashboard.html` - Interactive Plotly dashboard

### 4. Reports

**Location**: `data/outputs/`

- `etl_summary_report.json` - Pipeline execution summary

**Report Structure**:

```json
{
  "etl_summary": {
    "total_rows": 4101,
    "total_columns": 40,
    "date_range": "2008-08-08 to 2016-07-01"
  },
  "sentiment_distribution": {
    "positive": 2100,
    "negative": 2001
  },
  "text_statistics": {
    "avg_word_count": 150.5,
    "avg_news_count": 22.3
  }
}
```

## Troubleshooting

### Issue: "Java not found"

**Solution**:
```bash
# Install Java JDK 8 or 11
# Set JAVA_HOME environment variable
export JAVA_HOME=/path/to/java
```

### Issue: "Out of Memory"

**Solution**:
```python
# Increase Spark memory in config.py
SPARK_CONFIG = {
    "spark.driver.memory": "8g",
    "spark.executor.memory": "8g"
}
```

### Issue: "CSV file not found"

**Solution**:
```bash
# Ensure file is in correct location
ls data/raw/stock_senti_analysis.csv

# Or specify full path
python main.py --input /full/path/to/file.csv
```

### Issue: "Visualization errors"

**Solution**:
```bash
# Install missing dependencies
pip install matplotlib seaborn plotly wordcloud
```

## FAQ

### Q: How long does the pipeline take to run?

**A**: Typically 30-60 seconds for the full dataset (4,101 rows).

### Q: Can I use my own data?

**A**: Yes! Ensure your CSV has the required columns (Date, Label, Top1-Top25).

### Q: How do I view the interactive dashboard?

**A**: Open `app/Visualize/charts/interactive_dashboard.html` in any web browser.

### Q: Can I run this on a cluster?

**A**: Yes! Modify the Spark master configuration:

```python
SPARK_CONFIG = {
    "master": "spark://your-cluster:7077"
}
```

### Q: How do I export data to other formats?

**A**: Use the DataLoader class:

```python
loader = DataLoader(df)
loader.save_to_parquet("output.parquet")
loader.save_to_csv("output.csv")
loader.save_to_sqlite("output.db")
```

### Q: Where are the logs stored?

**A**: Logs are saved in the project root:
- `etl_pipeline_YYYYMMDD_HHMMSS.log` - Main log file
- `logs/errors.log` - Error log (rotating)
- `logs/performance_YYYYMMDD_HHMMSS.log` - Performance metrics

### Q: Can I customize the visualizations?

**A**: Yes! Edit `app/Visualize/visualizer.py` and modify the chart generation methods.

## Support

For issues or questions:
- Create an issue on GitHub
- Check the documentation
- Review the logs for error details

## License

MIT License - See LICENSE file for details
