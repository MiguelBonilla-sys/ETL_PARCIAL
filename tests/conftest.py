"""
Configuración de pytest con fixtures de Spark
"""
import pytest
from pyspark.sql import SparkSession
from pathlib import Path
import sys

# Agregar el directorio raíz al path
sys.path.insert(0, str(Path(__file__).parent.parent))


@pytest.fixture(scope="session")
def spark_session():
    """Fixture de sesión de Spark para tests"""
    spark = SparkSession.builder \
        .appName("ETL_Tests") \
        .master("local[2]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.memory", "1g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    
    yield spark
    
    spark.stop()


@pytest.fixture(scope="function")
def sample_data(spark_session):
    """Fixture con datos de muestra para tests"""
    data = [
        ("2020-01-01", 1, "News 1", "News 2", "News 3"),
        ("2020-01-02", 0, "News 4", "News 5", "News 6"),
        ("2020-01-03", 1, "News 7", "News 8", "News 9"),
    ]
    
    columns = ["Date", "Label", "Top1", "Top2", "Top3"]
    
    return spark_session.createDataFrame(data, columns)


@pytest.fixture(scope="function")
def temp_dir(tmp_path):
    """Fixture con directorio temporal"""
    return tmp_path
