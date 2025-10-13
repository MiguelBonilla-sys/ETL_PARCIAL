"""
Feature Engineering avanzado para análisis de sentimiento
"""
from pyspark.sql import DataFrame
from pyspark.sql.functions import *
from pyspark.ml.feature import HashingTF, IDF, Tokenizer, StopWordsRemover
from typing import List
import logging

logger = logging.getLogger(__name__)


class FeatureEngineer:
    """Crea características avanzadas para análisis de sentimiento"""
    
    def __init__(self, df: DataFrame):
        self.df = df
    
    def create_time_features(self) -> DataFrame:
        """Crea características temporales"""
        logger.info("⏰ Creating time-based features...")
        
        df = self.df
        
        # Características de período
        df = df.withColumn("is_weekend", 
            when((col("day_of_week") == 7) | (col("day_of_week") == 1), 1).otherwise(0))
        
        df = df.withColumn("quarter",
            when(col("month") <= 3, 1)
            .when(col("month") <= 6, 2)
            .when(col("month") <= 9, 3)
            .otherwise(4))
        
        # Días desde inicio del dataset
        min_date = df.agg(min("Date")).collect()[0][0]
        df = df.withColumn("days_since_start", datediff(col("Date"), lit(min_date)))
        
        return df
    
    def create_tfidf_features(self) -> DataFrame:
        """Crea características TF-IDF"""
        logger.info("📈 Creating TF-IDF features...")
        
        # Tokenización
        tokenizer = Tokenizer(inputCol="all_news", outputCol="words")
        df = tokenizer.transform(self.df)
        
        # Remover stop words
        remover = StopWordsRemover(inputCol="words", outputCol="filtered_words")
        df = remover.transform(df)
        
        # TF-IDF
        hashingTF = HashingTF(inputCol="filtered_words", outputCol="raw_features", numFeatures=100)
        tf = hashingTF.transform(df)
        
        idf = IDF(inputCol="raw_features", outputCol="tfidf_features")
        idfModel = idf.fit(tf)
        df = idfModel.transform(tf)
        
        return df
    
    def create_sentiment_indicators(self) -> DataFrame:
        """Crea indicadores de sentimiento basados en palabras clave"""
        logger.info("😊 Creating sentiment indicators...")
        
        df = self.df
        
        # Palabras positivas y negativas
        positive_words = ["gain", "profit", "up", "rise", "high", "bull", "growth", "positive"]
        negative_words = ["loss", "fall", "down", "drop", "low", "bear", "decline", "negative"]
        
        # Contar palabras positivas
        pos_pattern = "|".join(positive_words)
        df = df.withColumn("positive_word_count",
            size(split(lower(col("all_news")), pos_pattern)) - 1)
        
        # Contar palabras negativas
        neg_pattern = "|".join(negative_words)
        df = df.withColumn("negative_word_count",
            size(split(lower(col("all_news")), neg_pattern)) - 1)
        
        # Ratio de sentimiento
        df = df.withColumn("sentiment_ratio",
            when(col("negative_word_count") > 0,
                 col("positive_word_count") / col("negative_word_count"))
            .otherwise(col("positive_word_count")))
        
        return df
