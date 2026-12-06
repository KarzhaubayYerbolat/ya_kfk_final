ARG BASE_IMAGE=apache/spark:3.5.1-python3
FROM ${BASE_IMAGE}

ARG PIP_INDEX_URL=https://pypi.org/simple
ARG PIP_TRUSTED_HOST=pypi.org

# В образе Spark Python 3.8, поэтому берём kafka-python (чистый Python, без librdkafka)
USER root
RUN pip3 install --no-cache-dir --index-url "${PIP_INDEX_URL}" --trusted-host "${PIP_TRUSTED_HOST}" kafka-python==2.0.2
COPY analytics_job.py /app/analytics_job.py
USER spark

ENV HADOOP_USER_NAME=root PYTHONUNBUFFERED=1
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "/app/analytics_job.py"]
