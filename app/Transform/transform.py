"""
Pipeline de transformación y limpieza de datos
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, when, isnan, isnull, trim, lower, upper,
    regexp_replace, to_date, count, mean, stddev,
    coalesce, lit, concat_ws, length, size, split,
    array, expr, udf, pandas_udf, year, month, day,
    dayofweek, weekofyear, datediff
)
from pyspark.sql.types import *
from typing import Optional, List, Dict, Any
import logging
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent.parent))
from app.config.config import DATA_CONFIG

logger = logging.getLogger(__name__)


class DataTransformer:
    """Transforma y limpia datos de sentimiento"""
    
    def __init__(self, df: DataFrame):
        """
        Inicializa el transformador
        
        Args:
            df: DataFrame a transformar
        """
        self.df = df
        self.original_count = df.count()
        self.transformations_applied = []
    
    def clean_null_values(self) -> 'DataTransformer':
        """Limpia valores nulos en columnas específicas"""
        logger.info("🧹 Cleaning null values...")
        
        # Limpiar nulos en Top23, Top24, Top25
        for col_name in DATA_CONFIG["null_columns"]:
            if col_name in self.df.columns:
                self.df = self.df.withColumn(
                    col_name,
                    when(col(col_name).isNull() | (col(col_name) == ""), "")
                    .otherwise(col(col_name))
                )
        
        # Contar nulos restantes
        null_count = self.df.filter(
            col("Top23").isNull() | 
            col("Top24").isNull() | 
            col("Top25").isNull()
        ).count()
        
        logger.info(f"   Nulls after cleaning: {null_count}")
        self.transformations_applied.append("clean_nulls")
        
        return self
    
    def convert_date_column(self) -> 'DataTransformer':
        """Convierte la columna de fecha al formato correcto"""
        logger.info("📅 Converting date column...")
        
        date_col = DATA_CONFIG["date_column"]
        date_format = DATA_CONFIG["date_format"]
        
        self.df = self.df.withColumn(
            date_col,
            to_date(col(date_col), date_format)
        )
        
        # Agregar columnas temporales derivadas
        self.df = (self.df
            .withColumn("year", year(col(date_col)))
            .withColumn("month", month(col(date_col)))
            .withColumn("day", day(col(date_col)))
            .withColumn("day_of_week", dayofweek(col(date_col)))
            .withColumn("week_of_year", weekofyear(col(date_col)))
        )
        
        self.transformations_applied.append("convert_date")
        return self
    
    def remove_duplicates(self) -> 'DataTransformer':
        """Elimina filas duplicadas"""
        logger.info("🔄 Removing duplicates...")
        
        before_count = self.df.count()
        self.df = self.df.dropDuplicates(["Date"])
        after_count = self.df.count()
        
        logger.info(f"   Duplicates removed: {before_count - after_count}")
        self.transformations_applied.append("remove_duplicates")
        
        return self
    
    def create_sentiment_features(self) -> 'DataTransformer':
        """Crea características basadas en sentimiento"""
        logger.info("🎯 Creating sentiment features...")
        
        # Categoría de sentimiento
        self.df = self.df.withColumn(
            "sentiment",
            when(col("Label") == 1, "positive")
            .when(col("Label") == 0, "negative")
            .otherwise("unknown")
        )
        
        # Contar noticias no vacías
        news_cols = DATA_CONFIG["news_columns"]
        
        # Expresión para contar noticias no vacías
        count_expr = sum([
            when((col(c).isNotNull()) & (col(c) != ""), 1).otherwise(0)
            for c in news_cols
        ])
        
        self.df = self.df.withColumn("news_count", count_expr)
        
        # Longitud promedio de noticias
        length_expr = sum([
            when((col(c).isNotNull()) & (col(c) != ""), length(col(c))).otherwise(0)
            for c in news_cols
        ])
        
        self.df = self.df.withColumn(
            "avg_news_length",
            when(col("news_count") > 0, length_expr / col("news_count")).otherwise(0)
        )
        
        # Longitud total del texto
        self.df = self.df.withColumn("total_text_length", length_expr)
        
        self.transformations_applied.append("sentiment_features")
        return self
    
    def aggregate_news_text(self) -> 'DataTransformer':
        """Agrega todo el texto de noticias en una columna"""
        logger.info("📝 Aggregating news text...")
        
        news_cols = DATA_CONFIG["news_columns"]
        
        # Reemplazar nulos con strings vacíos
        for col_name in news_cols:
            self.df = self.df.withColumn(
                col_name,
                when(col(col_name).isNull(), "").otherwise(col(col_name))
            )
        
        # Concatenar todas las noticias
        self.df = self.df.withColumn(
            "all_news",
            concat_ws(" | ", *[col(c) for c in news_cols])
        )
        
        # Contar palabras totales
        self.df = self.df.withColumn(
            "word_count",
            size(split(col("all_news"), " "))
        )
        
        self.transformations_applied.append("aggregate_news")
        return self
    
    def add_text_statistics(self) -> 'DataTransformer':
        """Agrega estadísticas de texto adicionales"""
        logger.info("📊 Adding text statistics...")
        
        # Caracteres especiales
        self.df = self.df.withColumn(
            "exclamation_count",
            length(col("all_news")) - length(regexp_replace(col("all_news"), "!", ""))
        )
        
        self.df = self.df.withColumn(
            "question_count",
            length(col("all_news")) - length(regexp_replace(col("all_news"), "\\?", ""))
        )
        
        # Proporción de mayúsculas
        self.df = self.df.withColumn(
            "uppercase_ratio",
            when(length(col("all_news")) > 0,
                 (length(col("all_news")) - length(regexp_replace(col("all_news"), "[A-Z]", ""))) / 
                 length(col("all_news"))
            ).otherwise(0)
        )
        
        self.transformations_applied.append("text_statistics")
        return self
    
    def transform(self) -> DataFrame:
        """
        Ejecuta el pipeline completo de transformación
        
        Returns:
            DataFrame transformado
        """
        logger.info("🚀 Starting transformation pipeline...")
        
        (self
            .clean_null_values()
            .convert_date_column()
            .remove_duplicates()
            .create_sentiment_features()
            .aggregate_news_text()
            .add_text_statistics()
        )
        
        final_count = self.df.count()
        
        logger.info(f"✅ Transformation complete")
        logger.info(f"   Original rows: {self.original_count:,}")
        logger.info(f"   Final rows: {final_count:,}")
        logger.info(f"   Transformations applied: {', '.join(self.transformations_applied)}")
        
        return self.df
    
    def get_summary(self) -> Dict[str, Any]:
        """Obtiene un resumen de las transformaciones"""
        return {
            "original_rows": self.original_count,
            "final_rows": self.df.count(),
            "columns_added": len(self.df.columns) - len(DATA_CONFIG["news_columns"]) - 2,
            "transformations": self.transformations_applied
        }
