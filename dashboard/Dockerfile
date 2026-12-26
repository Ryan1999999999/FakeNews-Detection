FROM python:3.11-slim

RUN pip install --no-cache-dir streamlit pandas "pyhive[hive_pure_sasl]" thrift thrift-sasl pure-sasl kafka-python

WORKDIR /app
CMD ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
