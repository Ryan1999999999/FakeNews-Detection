FROM eclipse-temurin:8-jdk

RUN apt-get update && apt-get install -y curl procps mysql-client && rm -rf /var/lib/apt/lists/*

# Versions choisies pour être compatibles entre elles (Hadoop 2.x)
RUN curl -fsSL https://archive.apache.org/dist/hadoop/common/hadoop-2.7.7/hadoop-2.7.7.tar.gz | tar xz -C /opt && mv /opt/hadoop-2.7.7 /opt/hadoop
RUN curl -fsSL https://archive.apache.org/dist/pig/pig-0.17.0/pig-0.17.0.tar.gz | tar xz -C /opt && mv /opt/pig-0.17.0 /opt/pig
RUN curl -fsSL https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz | tar xz -C /opt && mv /opt/sqoop-1.4.7.bin__hadoop-2.6.0 /opt/sqoop

# Pilote MySQL et bibliothèque requise par Sqoop
RUN curl -fsSL -o /opt/sqoop/lib/mysql-connector-java-5.1.49.jar https://repo1.maven.org/maven2/mysql/mysql-connector-java/5.1.49/mysql-connector-java-5.1.49.jar \
 && curl -fsSL -o /opt/sqoop/lib/commons-lang-2.6.jar https://repo1.maven.org/maven2/commons-lang/commons-lang/2.6/commons-lang-2.6.jar

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_COMMON_HOME=/opt/hadoop \
    HADOOP_HDFS_HOME=/opt/hadoop \
    HADOOP_MAPRED_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PIG_HOME=/opt/pig \
    SQOOP_HOME=/opt/sqoop \
    PATH=/opt/hadoop/bin:/opt/pig/bin:/opt/sqoop/bin:$PATH

COPY core-site.xml mapred-site.xml /opt/hadoop/etc/hadoop/

WORKDIR /work
CMD ["sleep", "infinity"]
