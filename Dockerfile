FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir jupyterlab==4.3.6 kafka-python==2.2.4 graphframes-py==0.9.3 numpy==1.26.4 psycopg[binary]==3.2.6
WORKDIR /project
ENV PYSPARK_PYTHON=python3 LANG=C.UTF-8 LC_ALL=C.UTF-8
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
