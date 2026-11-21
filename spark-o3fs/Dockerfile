
# syntax=docker/dockerfile:1

FROM docker.io/library/spark:3.5.7-scala2.12-java17-python3-ubuntu@sha256:29d541fe1e0bc429c8992af060761a28d38217165db04f67bd4d9a80d9d9e742

USER root

# Apache Iceberg Runtime 1.10.0
ADD --checksum=sha256:70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026 --chmod=644 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar

# Hadoop S3A connector: must match Hadoop 3.3.4
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/hadoop-aws-3.3.4.jar

# AWS SDK v1 bundle required by Hadoop 3.3.4
ADD --chmod=644 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar

# Iceberg S3FileIO needs AWS SDK v2 (shaded in this bundle). Without it the
# Silver/Gold S3 catalogs cannot use S3FileIO on Ozone S3G (runbook
# prerequisite; mirrors the ASUS image and gold_v1 setup).
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar /opt/spark/jars/iceberg-aws-bundle-1.10.0.jar

# Ozone S3G access through Python driver
RUN python3 -m pip install --no-cache-dir boto3

RUN mkdir -p /warehouse && chown 185:185 /warehouse

COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY examples/ /opt/spark/lab/

USER 185:185
WORKDIR /tmp
