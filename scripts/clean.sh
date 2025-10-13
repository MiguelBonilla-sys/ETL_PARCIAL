#!/bin/bash
# Clean output files and temporary data

echo "🧹 Cleaning ETL Pipeline outputs..."

# Function to remove directory contents
clean_dir() {
    if [ -d "$1" ]; then
        echo "  Cleaning $1..."
        find "$1" -mindepth 1 ! -name '.gitkeep' -delete
    fi
}

# Clean processed data
clean_dir "data/processed"

# Clean outputs
clean_dir "data/outputs"

# Clean visualizations
clean_dir "app/Visualize/charts"

# Clean logs
if [ -d "logs" ]; then
    echo "  Cleaning logs..."
    rm -f logs/*.log
fi

# Clean root logs
echo "  Cleaning root logs..."
rm -f etl_pipeline_*.log

# Clean Python cache
echo "  Cleaning Python cache..."
find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null
find . -type f -name "*.pyc" -delete 2>/dev/null
find . -type f -name "*.pyo" -delete 2>/dev/null

# Clean Spark temporary files
if [ -d "spark-warehouse" ]; then
    echo "  Cleaning Spark warehouse..."
    rm -rf spark-warehouse
fi

if [ -d "metastore_db" ]; then
    echo "  Cleaning metastore..."
    rm -rf metastore_db
fi

if [ -f "derby.log" ]; then
    rm -f derby.log
fi

# Clean pytest cache
if [ -d ".pytest_cache" ]; then
    echo "  Cleaning pytest cache..."
    rm -rf .pytest_cache
fi

if [ -d "htmlcov" ]; then
    echo "  Cleaning coverage reports..."
    rm -rf htmlcov
fi

if [ -f ".coverage" ]; then
    rm -f .coverage
fi

echo "✅ Cleanup complete!"
echo ""
echo "Note: Source data in data/raw/ was preserved"
