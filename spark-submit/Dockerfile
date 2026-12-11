FROM asus-spark-iceberg-o3fs:3.4.3
USER root
COPY service.py /opt/spark-submit/service.py
RUN chown -R 185:185 /opt/spark-submit
USER 185:185
WORKDIR /opt/spark-submit
ENTRYPOINT ["python3", "/opt/spark-submit/service.py"]
