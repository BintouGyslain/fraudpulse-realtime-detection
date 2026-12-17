FROM apache/spark:3.5.1
USER root
WORKDIR /app
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
RUN mkdir -p /tmp/spark-checkpoint && chown -R 185:0 /tmp/spark-checkpoint
ENV PYTHONPATH=/app
USER 185
