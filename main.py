#!/usr/bin/env python3
"""
ETL Pipeline Completo para Análisis de Sentimiento Dow Jones
Pipeline ETL que procesa datos de noticias financieras con análisis de sentimiento
Versión final que funciona completamente en Windows
"""

import sys
import os
import logging
import time
import json
from pathlib import Path
from typing import Dict, Any, Optional, List
from datetime import datetime

# Importar configuración de logging
from app.config.logging_config import setup_logging, get_logger, log_pipeline_start, log_pipeline_end

# PySpark imports
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, when, isnan, isnull, trim, lower, upper, regexp_replace, 
    to_date, count, mean, stddev, coalesce, lit, concat_ws, 
    length, size, split, array, expr, year, month, day, 
    dayofweek, weekofyear, datediff, sum as spark_sum, min as spark_min
)
from pyspark.sql.types import *
from pyspark.conf import SparkConf

# Data processing imports
import pandas as pd
import numpy as np
from textblob import TextBlob

# Visualization imports
import matplotlib.pyplot as plt
import seaborn as sns
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots

# Try to import wordcloud, if not available, create a mock
try:
    from wordcloud import WordCloud
    WORDCLOUD_AVAILABLE = True
except ImportError:
    WORDCLOUD_AVAILABLE = False
    print("⚠️ WordCloud not available. Word cloud visualizations will be skipped.")

# Configure logging
setup_logging()
logger = get_logger(__name__)

class ETLPipeline:
    """Pipeline ETL completo para análisis de sentimiento Dow Jones"""
    
    def __init__(self):
        self.spark = None
        self.start_time = None
        self.base_dir = Path(__file__).parent
        self.data_dir = self.base_dir / "data"
        self.raw_data_dir = self.data_dir / "raw"
        self.processed_data_dir = self.data_dir / "processed"
        self.outputs_dir = self.data_dir / "outputs"
        self.pipeline_dir = self.data_dir / "pipeline"
        self.charts_dir = self.base_dir / "charts"
        
        # Ensure directories exist
        for directory in [self.data_dir, self.raw_data_dir, self.processed_data_dir, self.outputs_dir, self.pipeline_dir, self.charts_dir]:
            directory.mkdir(parents=True, exist_ok=True)
    
    def setup_spark(self):
        """Configura la sesión de Spark optimizada para Windows"""
        logger.info("🚀 Setting up Spark session...")
        
        # Spark configuration optimized for Windows
        spark_config = {
            "app_name": "DowJones_Sentiment_ETL",
            "master": "local[*]",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.localShuffleReader.enabled": "true",
            "spark.sql.execution.arrow.pyspark.enabled": "false",  # Disable Arrow
            "spark.sql.shuffle.partitions": "200",
            "spark.sql.autoBroadcastJoinThreshold": "10485760",
            "spark.driver.memory": "4g",
            "spark.executor.memory": "4g",
            "spark.driver.maxResultSize": "2g",
            "spark.default.parallelism": "8",
            "spark.sql.legacy.timeParserPolicy": "LEGACY"
        }
        
        # Create Spark session
        spark_conf = SparkConf()
        spark_conf.setAppName(spark_config["app_name"])
        
        for key, value in spark_config.items():
            if key != "app_name":
                spark_conf.set(key, str(value))
        
        self.spark = SparkSession.builder.config(conf=spark_conf).getOrCreate()
        self.spark.sparkContext.setLogLevel("WARN")
        
        logger.info(f"✅ Spark session created: {spark_config['app_name']}")
        logger.info(f"   Spark version: {self.spark.version}")
        logger.info(f"   Master: {spark_config['master']}")
    
    def extract_data(self) -> DataFrame:
        """Extrae datos del archivo CSV con validación"""
        logger.info("📂 Extracting data...")
        
        # Define expected schema
        schema = StructType([
            StructField("Date", StringType(), True),
            StructField("Label", IntegerType(), True)
        ])
        
        # Add news columns
        for i in range(1, 26):
            schema.add(StructField(f"Top{i}", StringType(), True))
        
        # Read CSV file
        csv_path = self.raw_data_dir / "stock_senti_analysis.csv"
        df = self.spark.read.option("header", "true").schema(schema).csv(str(csv_path))
        
        logger.info(f"✅ Data extracted successfully")
        logger.info(f"   Rows: {df.count():,}")
        logger.info(f"   Columns: {len(df.columns)}")
        
        # Validate data
        logger.info("🔍 Validating extracted data...")
        total_rows = df.count()
        
        # Check for null values
        null_counts = {}
        for col_name in df.columns:
            null_count = df.filter(col(col_name).isNull()).count()
            if null_count > 0:
                null_counts[col_name] = null_count
                logger.info(f"   {col_name}: {null_count:,} ({null_count/total_rows*100:.2f}%)")
        
        return df
    
    def transform_data(self, df: DataFrame) -> DataFrame:
        """Transforma y limpia los datos"""
        logger.info("🔄 Transforming data...")
        
        original_count = df.count()
        
        # 1. Clean null values in specific columns
        logger.info("🧹 Cleaning null values...")
        for col_name in ["Top23", "Top24", "Top25"]:
            if col_name in df.columns:
                df = df.withColumn(
                    col_name,
                    when(col(col_name).isNull() | (col(col_name) == ""), "")
                    .otherwise(col(col_name))
                )
        
        # 2. Convert date column
        logger.info("📅 Converting date column...")
        df = df.withColumn("date_parsed", to_date(col("Date"), "yyyy-MM-dd"))
        
        # 3. Remove duplicates
        logger.info("🔄 Removing duplicates...")
        df = df.dropDuplicates()
        duplicates_removed = original_count - df.count()
        logger.info(f"   Duplicates removed: {duplicates_removed:,}")
        
        # 4. Create sentiment features
        logger.info("🎯 Creating sentiment features...")
        
        # Aggregate all news text
        news_columns = [f"Top{i}" for i in range(1, 26)]
        df = df.withColumn("all_news", concat_ws(" | ", *[col(c) for c in news_columns if c in df.columns]))
        
        # Simple sentiment classification based on Label
        df = df.withColumn("sentiment", 
            when(col("Label") == 1, "positive")
            .when(col("Label") == 0, "negative")
            .otherwise("neutral"))
        
        # 5. Add text statistics
        logger.info("📊 Adding text statistics...")
        df = df.withColumn("news_count", 
            sum([when(col(c).isNotNull() & (col(c) != ""), 1).otherwise(0) for c in news_columns if c in df.columns]))
        df = df.withColumn("total_text_length", length(col("all_news")))
        df = df.withColumn("avg_news_length", 
            when(col("news_count") > 0, col("total_text_length") / col("news_count"))
            .otherwise(0))
        
        # 6. Create time-based features
        logger.info("⏰ Creating time-based features...")
        df = df.withColumn("year", year(col("date_parsed")))
        df = df.withColumn("month", month(col("date_parsed")))
        df = df.withColumn("day", day(col("date_parsed")))
        df = df.withColumn("day_of_week", dayofweek(col("date_parsed")))
        df = df.withColumn("week_of_year", weekofyear(col("date_parsed")))
        df = df.withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), 1).otherwise(0))
        df = df.withColumn("quarter", 
            when(col("month").between(1, 3), 1)
            .when(col("month").between(4, 6), 2)
            .when(col("month").between(7, 9), 3)
            .otherwise(4))
        
        # 7. Add text analysis features
        logger.info("📝 Adding text analysis features...")
        df = df.withColumn("word_count", size(split(lower(col("all_news")), " ")))
        df = df.withColumn("exclamation_count", size(split(col("all_news"), "!")) - 1)
        df = df.withColumn("question_count", size(split(col("all_news"), "\\?")) - 1)
        
        # Calculate uppercase ratio
        df = df.withColumn("uppercase_count", 
            length(regexp_replace(col("all_news"), "[^A-Z]", "")))
        df = df.withColumn("uppercase_ratio",
            when(col("total_text_length") > 0,
                col("uppercase_count") / col("total_text_length"))
            .otherwise(0))
        
        # Add days since start
        min_date = df.select(spark_min("date_parsed")).collect()[0][0]
        if min_date:
            df = df.withColumn("days_since_start", datediff(col("date_parsed"), lit(min_date)))
        
        logger.info("✅ Transformation complete")
        logger.info(f"   Original rows: {original_count:,}")
        logger.info(f"   Final rows: {df.count():,}")
        
        return df
    
    def load_data(self, df: DataFrame) -> List[str]:
        """Carga datos usando métodos que funcionan en Windows"""
        logger.info("💾 Loading data...")
        
        output_files = []
        
        try:
            # Create directory if it doesn't exist
            os.makedirs(self.outputs_dir, exist_ok=True)
            
            # 1. Save summary report using collect() (small dataset)
            logger.info("Creating summary report...")
            summary_json_path = self.pipeline_dir / "pipeline_summary.json"
            summary_txt_path = self.pipeline_dir / "pipeline_summary.txt"
            
            # Get basic statistics
            total_rows = df.count()
            columns = df.columns
            
            # Get sentiment distribution
            sentiment_dist = df.groupBy("sentiment").count().collect()
            sentiment_dict = {row["sentiment"]: row["count"] for row in sentiment_dist}
            
            # Get date range
            date_range = df.select(spark_min("date_parsed"), spark_min("date_parsed")).collect()[0]
            
            # Get detailed null statistics for each column
            null_stats = {}
            for col_name in columns:
                null_count = df.filter(df[col_name].isNull()).count()
                null_percentage = (null_count / total_rows) * 100 if total_rows > 0 else 0
                null_stats[col_name] = {
                    "null_count": null_count,
                    "null_percentage": round(null_percentage, 2),
                    "non_null_count": total_rows - null_count
                }
            
            summary = {
                "execution_time": datetime.now().isoformat(),
                "total_records": total_rows,
                "columns": columns,
                "sentiment_distribution": sentiment_dict,
                "date_range": {
                    "min": str(date_range[0]) if date_range[0] else None,
                    "max": str(date_range[1]) if date_range[1] else None
                },
                "null_statistics": null_stats
            }
            
            # Save JSON summary
            with open(summary_json_path, 'w', encoding='utf-8') as f:
                json.dump(summary, f, indent=2, default=str)
            output_files.append(str(summary_json_path))
            logger.info(f"✅ JSON Summary saved: {summary_json_path}")
            
            # Save detailed TXT summary
            with open(summary_txt_path, 'w', encoding='utf-8') as f:
                f.write("=== RESUMEN DEL PIPELINE ETL ===\n")
                f.write(f"Fecha de ejecución: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
                f.write(f"Total de registros procesados: {total_rows:,}\n")
                f.write(f"Total de columnas: {len(columns)}\n\n")
                
                f.write("=== DISTRIBUCIÓN DE SENTIMIENTO ===\n")
                for sentiment, count in sentiment_dict.items():
                    percentage = (count / total_rows) * 100 if total_rows > 0 else 0
                    f.write(f"{sentiment.capitalize()}: {count:,} registros ({percentage:.1f}%)\n")
                f.write("\n")
                
                f.write("=== RANGO DE FECHAS ===\n")
                f.write(f"Fecha mínima: {date_range[0] if date_range[0] else 'N/A'}\n")
                f.write(f"Fecha máxima: {date_range[1] if date_range[1] else 'N/A'}\n\n")
                
                f.write("=== ESTADÍSTICAS DETALLADAS DE VALORES NULOS ===\n")
                f.write(f"{'Columna':<25} {'No Nulos':<10} {'Nulos':<10} {'% Nulos':<10} {'Estado':<15}\n")
                f.write("-" * 75 + "\n")
                
                for col_name, stats in null_stats.items():
                    non_null = stats["non_null_count"]
                    null_count = stats["null_count"]
                    null_pct = stats["null_percentage"]
                    
                    if null_pct == 0:
                        status = "✅ Completo"
                    elif null_pct < 5:
                        status = "⚠️ Pocos nulos"
                    elif null_pct < 20:
                        status = "⚠️ Algunos nulos"
                    else:
                        status = "❌ Muchos nulos"
                    
                    f.write(f"{col_name:<25} {non_null:<10,} {null_count:<10,} {null_pct:<10.2f} {status:<15}\n")
                
                f.write("\n=== COLUMNAS CON VALORES NULOS ===\n")
                columns_with_nulls = [(col, stats) for col, stats in null_stats.items() if stats["null_count"] > 0]
                
                if columns_with_nulls:
                    for col_name, stats in sorted(columns_with_nulls, key=lambda x: x[1]["null_percentage"], reverse=True):
                        f.write(f"• {col_name}: {stats['null_count']:,} nulos ({stats['null_percentage']:.2f}%)\n")
                else:
                    f.write("✅ No se encontraron valores nulos en ninguna columna\n")
                
                f.write("\n=== RESUMEN DE CALIDAD DE DATOS ===\n")
                complete_columns = sum(1 for stats in null_stats.values() if stats["null_count"] == 0)
                partial_columns = sum(1 for stats in null_stats.values() if 0 < stats["null_count"] < total_rows)
                empty_columns = sum(1 for stats in null_stats.values() if stats["null_count"] == total_rows)
                
                f.write(f"Columnas completamente llenas: {complete_columns}/{len(columns)} ({complete_columns/len(columns)*100:.1f}%)\n")
                f.write(f"Columnas parcialmente llenas: {partial_columns}/{len(columns)} ({partial_columns/len(columns)*100:.1f}%)\n")
                f.write(f"Columnas completamente vacías: {empty_columns}/{len(columns)} ({empty_columns/len(columns)*100:.1f}%)\n")
                
                f.write("\n=== INFORMACIÓN TÉCNICA ===\n")
                f.write(f"Pipeline ejecutado exitosamente\n")
                f.write(f"Archivos generados en: {self.pipeline_dir}\n")
                f.write(f"Datos procesados en: {self.processed_data_dir}\n")
                f.write(f"Base de datos SQLite en: {self.outputs_dir}\n")
                f.write(f"Visualizaciones en: {self.charts_dir}\n")
            
            output_files.append(str(summary_txt_path))
            logger.info(f"✅ TXT Summary saved: {summary_txt_path}")
            
            # 2. Save complete clean data as CSV in processed/
            logger.info("Saving complete clean data as CSV in processed/...")
            os.makedirs(self.processed_data_dir, exist_ok=True)
            csv_path = self.processed_data_dir / "dow_jones_sentiment_clean.csv"
            
            # Collect all data
            all_data = df.collect()
            
            if all_data:
                # Get column names
                columns = df.columns
                
                # Write CSV manually
                with open(csv_path, 'w', encoding='utf-8') as f:
                    # Write header
                    f.write(','.join(columns) + '\n')
                    
                    # Write data
                    for row in all_data:
                        values = []
                        for col in columns:
                            value = str(row[col]) if row[col] is not None else ''
                            # Escape commas and quotes
                            if ',' in value or '"' in value:
                                value = f'"{value.replace(chr(34), chr(34)*2)}"'
                            values.append(value)
                        f.write(','.join(values) + '\n')
                
                output_files.append(str(csv_path))
                logger.info(f"✅ Clean CSV saved: {csv_path}")
            
            # 3. Save to SQLite in outputs/
            logger.info("Saving to SQLite in outputs/...")
            sqlite_path = self.outputs_dir / "dow_jones_sentiment.db"
            
            # Convert to Pandas and save to SQLite
            pandas_df = df.toPandas()
            import sqlite3
            conn = sqlite3.connect(sqlite_path)
            pandas_df.to_sql('dow_jones_sentiment', conn, if_exists='replace', index=False)
            conn.close()
            output_files.append(str(sqlite_path))
            logger.info(f"✅ SQLite database saved: {sqlite_path}")
            
        except Exception as e:
            logger.error(f"❌ Error in load phase: {e}")
        
        return output_files
    
    def create_visualizations(self, df: DataFrame) -> List[str]:
        """Crea las 5 gráficas obligatorias usando el sistema modular mejorado"""
        logger.info("📊 Creating mandatory visualizations with improved modular system...")
        
        try:
            # Importar el generador de gráficas mejorado
            from app.Visualize.chart_generator import ChartGenerator
            
            # Crear instancia del generador con directorio charts
            chart_generator = ChartGenerator(output_dir="charts")
            
            # Generar todas las gráficas
            chart_files = chart_generator.generate_all_charts(df)
            
            logger.info(f"✅ Generated {len(chart_files)} charts successfully")
            return chart_files
            
        except ImportError as e:
            logger.error(f"❌ Error importing chart generator: {e}")
            logger.info("🔄 Falling back to basic visualization system...")
            return self._create_basic_visualizations(df)
        except Exception as e:
            logger.error(f"❌ Error creating visualizations: {e}")
            return []
    
    def _create_basic_visualizations(self, df: DataFrame) -> List[str]:
        """Sistema básico de visualizaciones como fallback"""
        logger.info("📊 Creating basic visualizations (fallback mode)...")
        
        chart_files = []
        
        try:
            # Set style
            plt.style.use('seaborn-v0_8-darkgrid')
            sns.set_palette("viridis")
            
            # 1. Balance de clases (Label 0/1)
            logger.info("Creating class balance chart...")
            label_data = df.groupBy("Label").count().collect()
            labels = [str(row["Label"]) for row in label_data]
            counts = [row["count"] for row in label_data]
            
            plt.figure(figsize=(10, 6))
            bars = plt.bar(labels, counts, color=['red', 'green'], alpha=0.7)
            plt.title('Class Balance (Label 0/1)', fontsize=16, fontweight='bold')
            plt.xlabel('Label', fontsize=12)
            plt.ylabel('Count', fontsize=12)
            
            # Add count labels on bars
            for bar, count in zip(bars, counts):
                plt.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 50,
                        f'{count:,}', ha='center', va='bottom', fontweight='bold')
            
            # Add percentage labels
            total = sum(counts)
            for i, (label, count) in enumerate(zip(labels, counts)):
                percentage = (count / total) * 100
                plt.text(i, count/2, f'{percentage:.1f}%', ha='center', va='center',
                        fontweight='bold', color='white', fontsize=14)
            
            plt.grid(axis='y', alpha=0.3)
            plt.tight_layout()
            class_balance_path = self.charts_dir / "class_balance.png"
            plt.savefig(class_balance_path, dpi=300, bbox_inches='tight')
            plt.close()
            chart_files.append(str(class_balance_path))
            logger.info(f"✅ Class balance chart saved")
            
        except Exception as e:
            logger.error(f"❌ Error creating basic visualizations: {e}")
        
        return chart_files
    
    def run(self):
        """Ejecuta el pipeline ETL completo"""
        self.start_time = time.time()
        
        try:
            logger.info("🚀 Starting Dow Jones Sentiment Analysis ETL Pipeline")
            logger.info("=" * 60)
            
            # Setup Spark
            self.setup_spark()
            
            # Extract
            df_raw = self.extract_data()
            
            # Transform
            df_transformed = self.transform_data(df_raw)
            
            # Load
            output_files = self.load_data(df_transformed)
            
            # Visualize
            chart_files = self.create_visualizations(df_transformed)
            
            # Summary
            duration = time.time() - self.start_time
            self.print_summary(duration, len(output_files), len(chart_files))
            
        except Exception as e:
            logger.error(f"❌ Pipeline failed: {e}")
            duration = time.time() - self.start_time if self.start_time else 0
            self.print_summary(duration, 0, 0, error=str(e))
        finally:
            if self.spark:
                self.spark.stop()
                logger.info("🛑 Spark session stopped")
    
    def print_summary(self, duration: float, output_files: int, chart_files: int, error: str = None):
        """Imprime resumen del pipeline"""
        print("\n" + "=" * 70)
        print("                    PIPELINE SUMMARY")
        print("=" * 70)
        
        if error:
            print(f"Status: FAILED ❌")
            print(f"Error: {error}")
        else:
            print(f"Status: SUCCESS ✅")
        
        print(f"Duration: {duration:.2f} seconds")
        print(f"Output files: {output_files}")
        print(f"Charts generated: {chart_files}")
        
        if output_files > 0:
            print(f"\n📁 Output directory: {self.outputs_dir}")
        if chart_files > 0:
            print(f"📊 Charts directory: {self.charts_dir}")
        
        print("=" * 70)

def main():
    """Función principal"""
    start_time = time.time()
    
    try:
        # Registrar inicio del pipeline
        log_pipeline_start()
        
        pipeline = ETLPipeline()
        pipeline.run()
        
        # Calcular duración y registrar fin exitoso
        duration = time.time() - start_time
        log_pipeline_end(duration, "SUCCESS")
        
    except KeyboardInterrupt:
        duration = time.time() - start_time
        logger.info("🛑 Pipeline interrupted by user")
        log_pipeline_end(duration, "INTERRUPTED")
    except Exception as e:
        duration = time.time() - start_time
        logger.error(f"💥 Unexpected error: {e}")
        log_pipeline_end(duration, "ERROR")

if __name__ == "__main__":
    main()