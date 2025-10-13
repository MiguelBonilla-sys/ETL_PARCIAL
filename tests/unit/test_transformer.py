"""
Tests unitarios para el módulo de transformación
"""
import pytest
from pyspark.sql.functions import col
from app.Transform.transform import DataTransformer


class TestDataTransformer:
    """Tests para la clase DataTransformer"""
    
    def test_clean_null_values(self, spark_session):
        """Test de limpieza de valores nulos"""
        data = [
            ("2020-01-01", 1, "News1", None, ""),
            ("2020-01-02", 0, "News2", "News3", None),
        ]
        df = spark_session.createDataFrame(data, ["Date", "Label", "Top1", "Top23", "Top24"])
        
        transformer = DataTransformer(df)
        transformer.clean_null_values()
        
        # Verificar que los nulos fueron reemplazados
        result = transformer.df.collect()
        assert result[0]["Top23"] == ""
        assert result[0]["Top24"] == ""
    
    def test_create_sentiment_features(self, spark_session):
        """Test de creación de características de sentimiento"""
        data = [
            ("2020-01-01", 1, "News1", "News2"),
            ("2020-01-02", 0, "News3", "News4"),
        ]
        df = spark_session.createDataFrame(data, ["Date", "Label", "Top1", "Top2"])
        
        transformer = DataTransformer(df)
        transformer.create_sentiment_features()
        
        # Verificar que se creó la columna sentiment
        assert "sentiment" in transformer.df.columns
        
        result = transformer.df.collect()
        assert result[0]["sentiment"] == "positive"
        assert result[1]["sentiment"] == "negative"
    
    def test_aggregate_news_text(self, spark_session):
        """Test de agregación de texto de noticias"""
        data = [
            ("2020-01-01", 1, "News1", "News2", "News3"),
        ]
        df = spark_session.createDataFrame(data, ["Date", "Label", "Top1", "Top2", "Top3"])
        
        transformer = DataTransformer(df)
        transformer.aggregate_news_text()
        
        # Verificar que se creó la columna all_news
        assert "all_news" in transformer.df.columns
        assert "word_count" in transformer.df.columns
    
    def test_get_summary(self, spark_session, sample_data):
        """Test de obtención de resumen"""
        transformer = DataTransformer(sample_data)
        summary = transformer.get_summary()
        
        assert "original_rows" in summary
        assert "final_rows" in summary
        assert summary["original_rows"] == 3
