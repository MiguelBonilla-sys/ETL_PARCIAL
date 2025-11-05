# ==========================================
# ETL Pipeline - Dow Jones Sentiment Analysis
# Multi-stage Docker build for production (Optimized)
# ==========================================

# Stage 1: Base image with Java and Python (Debian Slim)
FROM python:3.11-slim as base

# Metadata
LABEL maintainer="MiguelBonilla-sys"
LABEL description="ETL Pipeline for Dow Jones Sentiment Analysis with PySpark"
LABEL version="2.0.0-optimized"

# Set environment variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DEBIAN_FRONTEND=noninteractive

# Install system dependencies and Java (minimized)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-21-jre-headless \
    procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

# Set Java environment variables
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Create app directory and user
WORKDIR /app
RUN useradd -m -u 1000 etl_user && chown -R etl_user:etl_user /app

# ==========================================
# Stage 2: Dependencies installation
# ==========================================
FROM base as dependencies

# Copy requirements first for layer caching
COPY --chown=etl_user:etl_user requirements.txt .

# Upgrade pip and install Python dependencies
RUN pip install --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -r requirements.txt

# Download NLTK data (required for textblob)
RUN python -c "import nltk; nltk.download('punkt', quiet=True); nltk.download('brown', quiet=True)"

# Clean pip cache
RUN rm -rf ~/.cache/pip /tmp/*

# ==========================================
# Stage 3: Production image
# ==========================================
FROM base as production

# Copy Python packages from dependencies stage
COPY --from=dependencies /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages
COPY --from=dependencies /usr/local/bin /usr/local/bin
COPY --from=dependencies /root/nltk_data /root/nltk_data

# Copy application code
COPY --chown=etl_user:etl_user app/ ./app/
COPY --chown=etl_user:etl_user main.py .
COPY --chown=etl_user:etl_user README.md .

# Create necessary directories
RUN mkdir -p data/raw data/processed data/outputs data/logs data/pipeline charts && \
    chown -R etl_user:etl_user data charts

# Verify Spark installation
RUN python -c "from pyspark.sql import SparkSession; print('✅ PySpark successfully installed')"

# Switch to non-root user
USER etl_user

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import sys; sys.exit(0)"

# Expose port for potential web interface (optional)
EXPOSE 8080

# Default command
CMD ["python", "main.py"]

# ==========================================
# Stage 4: Development image (optional)
# ==========================================
FROM production as development

USER root

# Install additional development tools
RUN pip install --no-cache-dir \
    ipython \
    jupyter \
    notebook

# Copy test files
COPY --chown=etl_user:etl_user tests/ ./tests/

USER etl_user

# Override command for development
CMD ["bash"]
