FROM docker.io/library/spark:3.5.7-scala2.12-java17-python3-ubuntu@sha256:29d541fe1e0bc429c8992af060761a28d38217165db04f67bd4d9a80d9d9e742

USER root
COPY vendor/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/spark/jars/
RUN echo '70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026  /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar' | sha256sum --check -
USER 185:185
WORKDIR /workspace/runtime
