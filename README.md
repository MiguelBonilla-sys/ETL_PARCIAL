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

### Windows

```powershell
# Clonar repositorio
git clone https://github.com/yourusername/etl-dow-jones.git
cd etl-dow-jones

# Crear entorno virtual
python -m venv .venv
.venv\Scripts\activate

# Instalar dependencias (método recomendado)
.\install_windows.ps1

# O alternativamente:
.\install_windows.bat

# Si hay problemas con wordcloud:
pip install -r requirements-minimal.txt
```

### Linux/macOS

```bash
# Clonar repositorio
git clone https://github.com/yourusername/etl-dow-jones.git
cd etl-dow-jones

# Ejecutar script de setup
bash scripts/setup.sh

# O manualmente:
python -m venv venv
source venv/bin/activate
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
- `charts/balance_clases.png` - Distribución de clases de sentimiento
- `charts/valores_nulos.png` - Análisis de valores faltantes
- `charts/evolucion_sentimiento.png` - Evolución temporal del sentimiento
- `charts/top_unigrams.png` - Palabras más frecuentes
- `charts/top_bigrams.png` - Pares de palabras más frecuentes

> 📊 **Ver explicación detallada**: [docs/explain_charts.md](docs/explain_charts.md)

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

- [Explicación de Gráficas](docs/explain_charts.md) - Análisis detallado de cada visualización generada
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

### Windows - WordCloud Installation Issues
```powershell
# Si wordcloud falla, usar versión mínima:
pip install -r requirements-minimal.txt

# O instalar wordcloud manualmente:
pip install --only-binary=all wordcloud

# Si sigue fallando, el pipeline funcionará sin wordcloud
```

### Java no encontrado
```bash
# Windows
set JAVA_HOME=C:\Program Files\Java\jdk-11
# O instalar Java JDK 8 o 11 desde Oracle/OpenJDK

# Linux/macOS
export JAVA_HOME=/path/to/java
```

### Out of Memory
```python
# Aumentar memoria en config.py
SPARK_CONFIG = {
    "spark.driver.memory": "8g"
}
```

### PowerShell Execution Policy (Windows)
```powershell
# Si no puedes ejecutar scripts de PowerShell:
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```

## 📊 Métricas de Performance

- **Tiempo de ejecución**: < 60 segundos
- **Memoria utilizada**: < 4GB
- **Registros procesados**: 4,101
- **Visualizaciones generadas**: 5 + 1 dashboard
- **Formatos de salida**: 4

## 📄 Licencia

MIT License - Ver [LICENSE](LICENSE) para más detalles.


---

**⭐ Si este proyecto te fue útil, considera darle una estrella!**
