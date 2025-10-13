"""
Tests de integración end-to-end para el pipeline ETL
"""
import pytest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent.parent))


class TestETLPipeline:
    """Tests de integración del pipeline completo"""
    
    def test_pipeline_basic_flow(self, spark_session, tmp_path):
        """Test del flujo básico del pipeline"""
        # Este test valida que el pipeline puede ejecutarse end-to-end
        # En producción se ejecutaría con datos reales
        
        from app.Extract.extract import DataExtractor
        from app.Transform.transform import DataTransformer
        from app.Load.loader import DataLoader
        
        # Crear CSV de prueba
        csv_file = tmp_path / "test_data.csv"
        csv_content = """Date,Label,Top1,Top2,Top3,Top4,Top5,Top6,Top7,Top8,Top9,Top10,Top11,Top12,Top13,Top14,Top15,Top16,Top17,Top18,Top19,Top20,Top21,Top22,Top23,Top24,Top25
2020-01-01,1,News1,News2,News3,News4,News5,News6,News7,News8,News9,News10,News11,News12,News13,News14,News15,News16,News17,News18,News19,News20,News21,News22,,,
2020-01-02,0,News1,News2,News3,News4,News5,News6,News7,News8,News9,News10,News11,News12,News13,News14,News15,News16,News17,News18,News19,News20,News21,News22,,,"""
        csv_file.write_text(csv_content)
        
        # Extracción
        extractor = DataExtractor(spark_session)
        df = extractor.extract_csv(str(csv_file), validate_schema=False)
        assert df.count() == 2
        
        # Transformación
        transformer = DataTransformer(df)
        df_transformed = transformer.transform()
        assert "sentiment" in df_transformed.columns
        
        # Carga
        loader = DataLoader(df_transformed)
        output_path = str(tmp_path / "output.parquet")
        loader.save_to_parquet(output_path)
        
        # Verificar que se guardó
        assert (tmp_path / "output.parquet").exists()
    
    def test_data_quality_validation(self, spark_session, sample_data):
        """Test de validación de calidad de datos"""
        from app.Utils.validators import DataValidator
        
        validator = DataValidator(sample_data)
        validator.validate_schema(["Date", "Label", "Top1", "Top2", "Top3"])
        validator.validate_row_count(expected_min=1, expected_max=10)
        
        success, report = validator.run_all_validations()
        
        assert "passed" in report
        assert report["total_checks"] >= 0
