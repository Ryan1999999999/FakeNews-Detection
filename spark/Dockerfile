FROM apache/spark:3.5.3-python3

USER root
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
 && pip install --no-cache-dir transformers pandas pyarrow numpy kafka-python

WORKDIR /work