FROM eclipse-temurin:8-jre-jammy
 
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y curl tar procps python3 python3-pip \
    && rm -rf /var/lib/apt/lists/*
 
ENV SPARK_VERSION=3.5.7
ENV HADOOP_VERSION=3.2.1
 
RUN curl -fL https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-without-hadoop.tgz \
    -o /tmp/spark.tgz \
    && tar -xzf /tmp/spark.tgz -C /opt \
    && mv /opt/spark-${SPARK_VERSION}-bin-without-hadoop /opt/spark \
    && rm /tmp/spark.tgz
 
RUN curl -fL https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    -o /tmp/hadoop.tgz \
    && tar -xzf /tmp/hadoop.tgz -C /opt \
    && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop \
    && rm /tmp/hadoop.tgz
 
ENV JAVA_HOME=/opt/java/openjdk
ENV HADOOP_HOME=/opt/hadoop
ENV SPARK_HOME=/opt/spark
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV SPARK_DIST_CLASSPATH=/opt/hadoop/etc/hadoop:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/hdfs:/opt/hadoop/share/hadoop/hdfs/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/yarn/lib/*:/opt/hadoop/share/hadoop/yarn/*:/opt/hadoop/share/hadoop/mapreduce/lib/*:/opt/hadoop/share/hadoop/mapreduce/*
 
ENV PATH=${JAVA_HOME}/bin:${HADOOP_HOME}/bin:${SPARK_HOME}/bin:${PATH}
 
COPY conf/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY conf/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml
 
RUN java -version && hadoop version && spark-submit --version
WORKDIR /opt/spark
