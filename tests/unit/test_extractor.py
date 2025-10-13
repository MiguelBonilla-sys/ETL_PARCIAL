"""
Tests unitarios para el módulo de extracción
"""
import pytest
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from app.Extract.extract import DataExtractor


class TestDataExtractor:
    """Tests para la clase DataExtractor"""
    
    def test_define_schema(self, spark_session):
        """Test que el schema se define correctamente"""
        extractor = DataExtractor(spark_session)
        schema = extractor._define_schema()
        
        assert isinstance(schema, StructType)
        assert len(schema.fields) == 27  # 2 + 25 columnas
        assert schema.fields[0].name == "Date"
        assert schema.fields[1].name == "Label"
    
    def test_extract_csv_with_sample_data(self, spark_session, tmp_path):
        """Test de extracción de CSV con datos de muestra"""
        # Crear CSV temporal
        csv_file = tmp_path / "test_data.csv"
        csv_content = "Date,Label,Top1,Top2,Top3\n2020-01-01,1,News1,News2,News3\n"
        csv_file.write_text(csv_content)
        
        extractor = DataExtractor(spark_session)
        df = extractor.extract_csv(str(csv_file), validate_schema=False)
        
        assert df.count() == 1
        assert "Date" in df.columns
        assert "Label" in df.columns
    
    def test_get_sample(self, spark_session, sample_data):
        """Test de obtención de muestra"""
        extractor = DataExtractor(spark_session)
        extractor.extracted_data = sample_data
        
        sample = extractor.get_sample(n=2)
        
        assert len(sample) == 2
        assert isinstance(sample[0], dict)
    
    def test_get_statistics(self, spark_session, sample_data):
        """Test de obtención de estadísticas"""
        extractor = DataExtractor(spark_session)
        extractor.extracted_data = sample_data
        
        stats = extractor.get_statistics()
        
        assert stats["total_rows"] == 3
        assert "total_columns" in stats
        assert "columns" in stats
