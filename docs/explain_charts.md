# 📊 Explicación de Gráficas - ETL Pipeline Dow Jones

Este documento explica en detalle cada una de las gráficas generadas por el pipeline ETL para el análisis de sentimiento del Dow Jones.

## 📈 Gráficas Generadas

### 1. 📊 Distribución de Clases de Sentimiento (`balance_clases.png`)

**Propósito**: Analizar el balance de clases en el dataset de sentimiento.

**Descripción**:
- **Tipo**: Gráfico de barras vertical
- **Datos**: Distribución de la columna `Label` (0 = Negativo, 1 = Positivo)
- **Incluye**: Valores nulos como categoría "Missing"
- **Colores**: 
  - Verde (#2E8B57) para Missing y 0.0 (Negativo)
  - Rojo (#DC143C) para 1.0 (Positivo)

**Interpretación**:
- Muestra si el dataset está balanceado o sesgado hacia un tipo de sentimiento
- Los valores nulos indican registros sin clasificación
- Idealmente, las clases deberían estar balanceadas para un mejor entrenamiento de modelos

![Distribución de Clases de Sentimiento](../charts/balance_clases.png)

**Archivo**: `charts/balance_clases.png`

---

### 2. 🔍 Columnas con Valores Nulos (`valores_nulos.png`)

**Propósito**: Identificar qué columnas contienen valores faltantes en el dataset.

**Descripción**:
- **Tipo**: Gráfico de barras horizontal
- **Datos**: Conteo de valores nulos por columna
- **Filtrado**: Solo muestra columnas con valores nulos > 0
- **Ordenamiento**: De mayor a menor cantidad de valores nulos
- **Color**: Rojo (#FF6B6B) para destacar problemas de calidad

**Interpretación**:
- Ayuda a identificar problemas de calidad de datos
- Permite priorizar qué columnas necesitan limpieza
- Esencial para el proceso de transformación de datos

![Columnas con Valores Nulos](../charts/valores_nulos.png)

**Archivo**: `charts/valores_nulos.png`

---

### 3. 📅 Comparación Anual de Sentimiento (`evolucion_sentimiento.png`)

**Propósito**: Analizar la evolución temporal del sentimiento de las noticias a lo largo de los años.

**Descripción**:
- **Tipo**: Gráfico de barras agrupadas
- **Datos**: Conteo de noticias por año y tipo de sentimiento
- **Agrupación**: Dos barras por año (Negativas y Positivas)
- **Colores**:
  - Light Coral para noticias negativas (0)
  - Light Blue para noticias positivas (1)
- **Período**: 2008-2016 (según el dataset)

**Interpretación**:
- Muestra tendencias temporales en el sentimiento
- Permite identificar años con mayor volatilidad emocional
- Útil para correlacionar con eventos económicos históricos
- Ayuda a entender la evolución del mercado a través del tiempo

![Comparación Anual de Sentimiento](../charts/evolucion_sentimiento.png)

**Archivo**: `charts/evolucion_sentimiento.png`

---

### 4. 🔤 Top Unigramas (`top_unigrams.png`)

**Propósito**: Identificar las palabras más frecuentes en las noticias del Dow Jones.

**Descripción**:
- **Tipo**: Gráfico de barras horizontal
- **Datos**: Top 20 palabras más frecuentes (unigramas)
- **Procesamiento**: 
  - Eliminación de stop words en inglés
  - Filtrado de palabras muy comunes (max_df=0.95)
  - Ordenamiento por frecuencia descendente
- **Color**: Azul claro (#87CEEB)

**Interpretación**:
- Revela los temas más discutidos en las noticias financieras
- Palabras como "market", "stock", "company" son esperadas
- Ayuda a entender el vocabulario típico del sector financiero
- Útil para análisis de sentimiento y clasificación de texto

![Top Unigramas](../charts/top_unigrams.png)

**Archivo**: `charts/top_unigrams.png`

---

### 5. 🔗 Top Bigramas (`top_bigrams.png`)

**Propósito**: Identificar las combinaciones de dos palabras más frecuentes en las noticias.

**Descripción**:
- **Tipo**: Gráfico de barras horizontal
- **Datos**: Top 20 pares de palabras más frecuentes (bigramas)
- **Procesamiento**: 
  - Eliminación de stop words en inglés
  - Filtrado de bigramas muy comunes (max_df=0.95)
  - Ordenamiento por frecuencia descendente
- **Color**: Rosa claro (#FFB6C1)

**Interpretación**:
- Proporciona contexto más rico que los unigramas
- Bigramas como "stock market", "financial crisis" ofrecen más significado
- Útil para entender frases y conceptos clave en finanzas
- Mejora la precisión en análisis de sentimiento al capturar contexto

![Top Bigramas](../charts/top_bigrams.png)

**Archivo**: `charts/top_bigrams.png`

---

## 🎯 Utilidad de las Gráficas

### Para Análisis de Datos
- **Calidad**: Las gráficas 1 y 2 ayudan a evaluar la calidad del dataset
- **Distribución**: La gráfica 1 muestra el balance de clases
- **Completitud**: La gráfica 2 identifica datos faltantes

### Para Análisis Temporal
- **Tendencias**: La gráfica 3 revela patrones temporales
- **Eventos**: Permite correlacionar con crisis financieras históricas
- **Volatilidad**: Muestra años de mayor incertidumbre en el mercado

### Para Análisis de Texto
- **Vocabulario**: Las gráficas 4 y 5 revelan el lenguaje típico
- **Contexto**: Los bigramas proporcionan más contexto que palabras individuales
- **Dominio**: Ayuda a entender el dominio específico de las finanzas

### Para Machine Learning
- **Preprocesamiento**: Identifica qué datos necesitan limpieza
- **Balance**: Evalúa si se necesita balanceo de clases
- **Features**: Los n-grams pueden usarse como features para modelos

## 📋 Especificaciones Técnicas

### Configuración de Visualización
- **DPI**: 300 (alta resolución)
- **Formato**: PNG
- **Estilo**: Seaborn darkgrid
- **Paleta**: Viridis
- **Tamaño**: Optimizado para cada tipo de gráfica

### Procesamiento de Datos
- **Framework**: PySpark para procesamiento distribuido
- **Conversión**: Pandas para visualización
- **Vectorización**: Scikit-learn CountVectorizer para n-grams
- **Filtrado**: Stop words y filtros de frecuencia

### Almacenamiento
- **Directorio**: `charts/`
- **Nomenclatura**: Descriptiva y consistente
- **Metadatos**: Incluidos en logs del pipeline

---

## 🔧 Generación de Gráficas

Las gráficas se generan automáticamente durante la ejecución del pipeline ETL usando la clase `ChartGenerator` ubicada en `app/Visualize/chart_generator.py`.

### Comando de Ejecución
```bash
python main.py
```

### Generación Manual
```python
from app.Visualize.chart_generator import ChartGenerator

# Crear generador
generator = ChartGenerator(output_dir="charts")

# Generar todas las gráficas
generator.generate_all_charts(spark_dataframe)
```

---

**📝 Nota**: Todas las gráficas se generan con alta calidad (300 DPI) y están optimizadas para presentaciones y documentación técnica.
