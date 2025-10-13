# 📊 ETL Pipeline - Dow Jones Sentiment Analysis

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange)](https://spark.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Status](https://img.shields.io/badge/Status-Production-success)]()

ETL Pipeline completo para análisis de sentimiento de noticias del Dow Jones utilizando PySpark, con visualizaciones interactivas y almacenamiento multi-formato.

## 🚀 Features

- ✅ **Extracción robusta** con validación de schema
- 🔧 **Transformación avanzada** con feature engineering
- 💾 **Carga multi-formato** (Parquet, CSV, SQLite, JSON)
- 📊 **Visualizaciones** estáticas e interactivas
- 🧪 **Suite de tests** completa (unitarios e integración)
- 📝 **Logging avanzado** con múltiples handlers
- ✔️ **Validación de datos** con reglas de negocio
- ⚡ **Optimizado** con Spark AQE

## 📋 Requisitos

- Python 3.8+
- Java JDK 8 o 11
- 4GB+ RAM

## 🛠️ Instalación Rápida

```bash
# Clonar repositorio
git clone https://github.com/yourusername/etl-dow-jones.git
cd etl-dow-jones

# Ejecutar script de setup
bash scripts/setup.sh

# O manualmente:
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

## 🎯 Uso

### Ejecución Básica

```bash
python main.py
```

### Con Scripts de Automatización

```bash
# Setup completo
bash scripts/setup.sh

# Ejecutar pipeline
bash scripts/run_etl.sh

# Limpiar outputs
bash scripts/clean.sh
```

### Uso Avanzado

```bash
# Con archivo personalizado
bash scripts/run_etl.sh -i /path/to/data.csv

# Sin visualizaciones
bash scripts/run_etl.sh --skip-viz

# Modo verbose
bash scripts/run_etl.sh -v
```

## 📁 Estructura del Proyecto

```
ETL_PARCIAL/
├── app/
│   ├── config/          # Configuración
│   ├── Extract/         # Extracción de datos
│   ├── Transform/       # Transformación y feature engineering
│   ├── Load/            # Carga multi-formato
│   ├── Visualize/       # Generación de visualizaciones
│   └── Utils/           # Utilidades (logging, validators)
├── data/
│   ├── raw/             # Datos originales
│   ├── processed/       # Datos procesados
│   └── outputs/         # Salidas finales
├── tests/
│   ├── unit/            # Tests unitarios
│   └── integration/     # Tests de integración
├── docs/                # Documentación
├── scripts/             # Scripts de automatización
└── main.py              # Orquestador principal
```

## 📊 Dataset

**Fuente**: [Kaggle - Sentiment Analysis for Dow Jones DJIA Stock](https://www.kaggle.com/)

- **Registros**: 4,101 filas
- **Período**: 2008-2016
- **Columnas**: 27 (Date, Label, Top1-Top25)
- **Labels**: 0 (Negative), 1 (Positive)

## 🔄 Pipeline ETL

### 1. Extracción
- Lectura de CSV con PySpark
- Validación de schema
- Quality checks automáticos
- Estadísticas de datos

### 2. Transformación
- Limpieza de valores nulos
- Conversión de fechas
- Eliminación de duplicados
- Creación de features de sentimiento
- Agregación de texto
- Estadísticas de texto
- Feature engineering temporal
- Indicadores de sentimiento

### 3. Carga
- **Parquet**: Compresión Snappy
- **CSV**: Archivo único o particionado
- **SQLite**: Con índices optimizados
- **JSON**: Formato estructurado
- **Reporte**: Resumen en JSON

### 4. Visualización
- Distribución de sentimientos
- Análisis temporal
- Nubes de palabras
- Correlaciones
- Dashboard interactivo (Plotly)

## 📈 Salidas

### Datos Procesados
- `data/processed/sentiment_analysis.parquet`
- `data/processed/sentiment_analysis.csv`

### Base de Datos
- `data/outputs/sentiment_analysis.db`
- Tabla: `dow_jones_sentiment`

### Visualizaciones
- `app/Visualize/charts/sentiment_distribution.png`
- `app/Visualize/charts/temporal_analysis.png`
- `app/Visualize/charts/word_clouds.png`
- `app/Visualize/charts/news_correlation.png`
- `app/Visualize/charts/interactive_dashboard.html`

### Reportes
- `data/outputs/etl_summary_report.json`

## 🧪 Testing

```bash
# Todos los tests
pytest

# Tests unitarios
pytest tests/unit/

# Tests de integración
pytest tests/integration/

# Con coverage
pytest --cov=app tests/
```

## 📚 Documentación

- [Arquitectura Técnica](docs/architecture.md)
- [Guía de Usuario](docs/user_guide.md)

## ⚙️ Configuración

Editar `app/config/config.py`:

```python
# Configuración de datos
DATA_CONFIG = {
    "input_file": "stock_senti_analysis.csv",
    "encoding": "utf-8"
}

# Configuración de Spark
SPARK_CONFIG = {
    "spark.driver.memory": "4g",
    "spark.executor.memory": "4g"
}
```

## 🔧 Troubleshooting

### Java no encontrado
```bash
# Instalar Java JDK 8 o 11
# Configurar JAVA_HOME
export JAVA_HOME=/path/to/java
```

### Out of Memory
```python
# Aumentar memoria en config.py
SPARK_CONFIG = {
    "spark.driver.memory": "8g"
}
```

## 📊 Métricas de Performance

- **Tiempo de ejecución**: < 60 segundos
- **Memoria utilizada**: < 4GB
- **Registros procesados**: 4,101
- **Visualizaciones generadas**: 5 + 1 dashboard
- **Formatos de salida**: 4

## 🤝 Contribución

1. Fork el proyecto
2. Crear feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit cambios (`git commit -m 'Add AmazingFeature'`)
4. Push a la branch (`git push origin feature/AmazingFeature`)
5. Abrir Pull Request

## 📝 Metodología

Proyecto desarrollado siguiendo **GitFlow**:
- `main`: Producción
- `development`: Desarrollo
- `feature/*`: Nuevas características
- `release/*`: Preparación de releases

## 📄 Licencia

MIT License - Ver [LICENSE](LICENSE) para más detalles.

## 👥 Autor

Desarrollado como proyecto ETL para análisis de sentimiento financiero.

## 🙏 Agradecimientos

- Dataset: Kaggle Community
- PySpark: Apache Spark
- Visualizaciones: Matplotlib, Seaborn, Plotly

---

**⭐ Si este proyecto te fue útil, considera darle una estrella!**
