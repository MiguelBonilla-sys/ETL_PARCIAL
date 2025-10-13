#!/bin/bash
# Run ETL Pipeline with options

# Default values
INPUT_FILE="data/raw/stock_senti_analysis.csv"
SKIP_VIZ=false
VERBOSE=false

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -i|--input)
            INPUT_FILE="$2"
            shift 2
            ;;
        --skip-viz)
            SKIP_VIZ=true
            shift
            ;;
        -v|--verbose)
            VERBOSE=true
            shift
            ;;
        -h|--help)
            echo "Usage: ./run_etl.sh [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  -i, --input FILE    Input CSV file (default: data/raw/stock_senti_analysis.csv)"
            echo "  --skip-viz          Skip visualization phase"
            echo "  -v, --verbose       Verbose output"
            echo "  -h, --help          Show this help message"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use -h or --help for usage information"
            exit 1
            ;;
    esac
done

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║          ETL Pipeline Execution                              ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo ""
echo "📂 Input file: $INPUT_FILE"
echo "📊 Visualization: $([ "$SKIP_VIZ" = true ] && echo "Disabled" || echo "Enabled")"
echo "🔊 Verbose: $([ "$VERBOSE" = true ] && echo "Yes" || echo "No")"
echo ""

# Check if input file exists
if [ ! -f "$INPUT_FILE" ]; then
    echo "❌ Error: Input file not found: $INPUT_FILE"
    exit 1
fi

# Activate virtual environment if exists
if [ -d "venv" ]; then
    if [[ "$OSTYPE" == "msys" || "$OSTYPE" == "win32" ]]; then
        source venv/Scripts/activate
    else
        source venv/bin/activate
    fi
fi

# Run pipeline
echo "🚀 Starting ETL pipeline..."
echo ""

if [ "$VERBOSE" = true ]; then
    export PYTHONUNBUFFERED=1
    python main.py --input "$INPUT_FILE" $([ "$SKIP_VIZ" = true ] && echo "--skip-viz")
else
    python main.py --input "$INPUT_FILE" $([ "$SKIP_VIZ" = true ] && echo "--skip-viz") 2>&1 | grep -E "^(✅|❌|📊|💾|📈|⚠️)"
fi

EXIT_CODE=$?

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo "✅ Pipeline completed successfully!"
    echo ""
    echo "📁 Output files:"
    echo "  - Processed data: data/processed/"
    echo "  - Database: data/outputs/sentiment_analysis.db"
    echo "  - Visualizations: app/Visualize/charts/"
    echo "  - Report: data/outputs/etl_summary_report.json"
else
    echo "❌ Pipeline failed with exit code $EXIT_CODE"
    echo "Check the log file for details"
fi

exit $EXIT_CODE
