"""
Tests unitarios para el módulo de carga
"""
import pytest
from app.Load.loader import DataLoader
import sqlite3


class TestDataLoader:
    """Tests para la clase DataLoader"""
    
    def test_save_to_parquet(self, spark_session, sample_data, tmp_path):
        """Test de guardado en formato Parquet"""
        loader = DataLoader(sample_data)
        output_path = str(tmp_path / "test.parquet")
        
        result_path = loader.save_to_parquet(output_path)
        
        assert result_path == output_path
        assert (tmp_path / "test.parquet").exists()
    
    def test_save_to_csv(self, spark_session, sample_data, tmp_path):
        """Test de guardado en formato CSV"""
        loader = DataLoader(sample_data)
        output_path = str(tmp_path / "test.csv")
        
        result_path = loader.save_to_csv(output_path, single_file=False)
        
        assert result_path == output_path
        assert (tmp_path / "test.csv").exists()
    
    def test_save_to_sqlite(self, spark_session, sample_data, tmp_path):
        """Test de guardado en SQLite"""
        loader = DataLoader(sample_data)
        db_path = str(tmp_path / "test.db")
        
        result_path = loader.save_to_sqlite(db_path, "test_table")
        
        assert result_path == db_path
        assert (tmp_path / "test.db").exists()
        
        # Verificar que la tabla se creó
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='test_table'")
        assert cursor.fetchone() is not None
        conn.close()
    
    def test_create_summary_report(self, spark_session, tmp_path):
        """Test de creación de reporte resumen"""
        # Crear datos con columnas necesarias
        data = [
            ("2020-01-01", 1, "positive", 10, 5, 50.0),
            ("2020-01-02", 0, "negative", 8, 4, 40.0),
        ]
        df = spark_session.createDataFrame(
            data, 
            ["Date", "Label", "sentiment", "word_count", "news_count", "avg_news_length"]
        )
        
        loader = DataLoader(df)
        report_path = str(tmp_path / "report.json")
        
        report = loader.create_summary_report(report_path)
        
        assert "etl_summary" in report
        assert "sentiment_distribution" in report
        assert report["etl_summary"]["total_rows"] == 2
