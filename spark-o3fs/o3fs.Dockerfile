# o3fs.Dockerfile — overlay riêng, KHÔNG đụng image S3/Gold đang chạy
FROM asus-spark-iceberg:3.5.7-1.10.0

USER root

# 1) Gỡ client Hadoop 3.3.4 + guava/netty cũ để chỉ còn MỘT version Hadoop (3.4.3).
#    Hai version Hadoop trên cùng classpath là nguyên nhân VerifyError.
RUN rm -f /opt/spark/jars/hadoop-client-api-*.jar \
          /opt/spark/jars/hadoop-client-runtime-*.jar \
          /opt/spark/jars/hadoop-aws-*.jar \
          /opt/spark/jars/hadoop-shaded-guava-*.jar \
          /opt/spark/jars/hadoop-yarn-server-web-proxy-*.jar \
          /opt/spark/jars/guava-14.0.1.jar

# 2) Hadoop client 3.4.3 (shaded) + S3A connector (giữ nguyên đường S3).
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.3/hadoop-client-api-3.4.3.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.3/hadoop-client-runtime-3.4.3.jar /opt/spark/jars/
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.3/hadoop-aws-3.4.3.jar /opt/spark/jars/

# 3) Toan bo Ozone O3FS 2.2.1 lib (tự nhất quán, build tren Hadoop 3.4.3)
#    vao thu muc RIENG, dung extraClassPath de tranh xung phong bien voi
#    /opt/spark/jars (netty/grpc/protobuf dupe). Khoi dung bo duoi
#    o3fs_jars/ (tinh chon) vi bo 24 jar thiieu transitive (BouncyCastle,
#    OpenTelemetry...).
COPY ozone_full/ /opt/spark/ozone-client/
# ozone-filesystem-hadoop3 is a fat client jar with relocated protobuf. Keep
# one Ozone implementation/API set; thin Ozone jars use incompatible signatures.
RUN find /opt/spark/ozone-client -type f \
      \( -name 'ozone-*.jar' ! -name 'ozone-filesystem-hadoop3-2.2.1.jar' \
         -o -name 'hdds-*.jar' \
         -o -name 'hadoop-*.jar' \
         -o -name 'protobuf-java-*.jar' \
         -o -name 'jackson-*.jar' \
         -o -name 'slf4j-*.jar' \
         -o -name 'reload4j-*.jar' \) -delete

# Replace the base image config with the O3FS-specific configuration from this build context.
COPY config/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Wire tu dong: moi spark-submit (driver + executor) nhan bo Ozone
RUN { echo "spark.driver.extraClassPath /opt/spark/ozone-client/*"; \
      echo "spark.executor.extraClassPath /opt/spark/ozone-client/*"; } \
    >> /opt/spark/conf/spark-defaults.conf

USER 185:185
WORKDIR /tmp
