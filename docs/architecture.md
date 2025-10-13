# ETL Pipeline Architecture - Dow Jones Sentiment Analysis

## Overview

This document describes the technical architecture of the ETL pipeline for Dow Jones sentiment analysis.

## System Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     ETL PIPELINE                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────┐│
│  │ EXTRACT  │───▶│TRANSFORM │───▶│   LOAD   │───▶│ VIZ  ││
│  └──────────┘    └──────────┘    └──────────┘    └──────┘│
│       │               │                │             │     │
│       ▼               ▼                ▼             ▼     │
│   CSV Data      Feature Eng.    Multi-Format    Charts   │
│   Validation    Cleaning         Parquet/CSV    Dashboard │
│   Schema        Sentiment        SQLite/JSON              │
│                                                            │
└────────────────────────────────────────────────────────────┘
```

## Module Descriptions

### 1. Extract Module (`app/Extract/`)

**Purpose**: Extract and validate data from CSV sources

**Components**:
- `DataExtractor`: Main extraction class
  - Schema validation
  - CSV reading with PySpark
  - Data quality checks
  - Statistics generation

**Key Features**:
- Automatic schema inference
- Null value detection
- Column validation
- Sample data extraction

### 2. Transform Module (`app/Transform/`)

**Purpose**: Clean, transform, and engineer features

**Components**:
- `DataTransformer`: Pipeline transformation class
  - Null value cleaning
  - Date conversion
  - Duplicate removal
  - Sentiment feature creation
  - Text aggregation
  
- `FeatureEngineer`: Advanced feature engineering
  - Time-based features
  - TF-IDF features
  - Sentiment indicators

**Key Features**:
- Chained transformations
- Sentiment categorization
- Text statistics
- Word count analysis

### 3. Load Module (`app/Load/`)

**Purpose**: Save processed data in multiple formats

**Components**:
- `DataLoader`: Multi-format data loader
  - Parquet with Snappy compression
  - CSV single/multi-file
  - SQLite with indexes
  - JSON format
  - Summary report generation

**Key Features**:
- Format flexibility
- Compression optimization
- Database indexing
- Metadata tracking

### 4. Visualize Module (`app/Visualize/`)

**Purpose**: Generate insights through visualizations

**Components**:
- `SentimentVisualizer`: Visualization generator
  - Sentiment distribution plots
  - Temporal analysis
  - Word clouds
  - Correlation analysis
  - Interactive dashboards

**Key Features**:
- Static PNG charts (Matplotlib/Seaborn)
- Interactive HTML dashboards (Plotly)
- Word frequency analysis
- Trend visualization

### 5. Utils Module (`app/Utils/`)

**Purpose**: Provide utility functions and validation

**Components**:
- `ETLLogger`: Advanced logging system
  - Multi-handler logging
  - Performance tracking
  - Context management
  
- `DataValidator`: Data quality validation
  - Schema validation
  - Type checking
  - Null thresholds
  - Business rules

## Data Flow

1. **Extraction Phase**:
   - Read CSV from `data/raw/`
   - Validate schema (27 columns: Date, Label, Top1-Top25)
   - Check data quality
   - Generate statistics

2. **Transformation Phase**:
   - Clean null values in Top23-25
   - Convert dates to proper format
   - Remove duplicates by date
   - Create sentiment labels (positive/negative)
   - Aggregate news text
   - Calculate text statistics
   - Engineer time features
   - Create sentiment indicators

3. **Loading Phase**:
   - Save to Parquet (`data/processed/`)
   - Save to CSV (`data/processed/`)
   - Save to SQLite (`data/outputs/`)
   - Save to JSON (`data/outputs/`)
   - Generate summary report

4. **Visualization Phase**:
   - Load data from SQLite
   - Generate 5 static charts
   - Create interactive dashboard
   - Save to `app/Visualize/charts/`

## Technology Stack

- **PySpark 3.5.0**: Distributed data processing
- **Pandas 2.3.2**: Data manipulation
- **Matplotlib/Seaborn**: Static visualizations
- **Plotly**: Interactive dashboards
- **WordCloud**: Text visualization
- **SQLite**: Data storage
- **pytest**: Testing framework

## Performance Optimizations

### Spark Optimizations:
- Adaptive Query Execution (AQE) enabled
- Broadcast joins for small tables
- Dynamic partition coalescing
- Arrow-based PyArrow integration
- Optimized shuffle partitions

### Data Processing:
- Lazy evaluation
- Strategic caching
- Efficient transformations
- Minimal shuffles

## Error Handling

- Comprehensive try-catch blocks
- Detailed error logging
- Graceful degradation
- Resource cleanup in finally blocks

## Scalability

The pipeline is designed to scale:
- Spark handles distributed processing
- Configurable memory settings
- Adjustable parallelism
- Partition optimization

## Security Considerations

- No hardcoded credentials
- Environment variable support
- Secure file permissions
- Input validation

## Monitoring & Logging

- Multi-level logging (DEBUG, INFO, WARNING, ERROR)
- Performance metrics tracking
- Execution time monitoring
- Error tracking and reporting

## Future Enhancements

- Real-time streaming support
- ML model integration
- Cloud deployment (AWS/Azure)
- API endpoints
- Automated scheduling
