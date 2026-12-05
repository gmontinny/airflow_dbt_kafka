FROM apache/hive:3.1.3
USER root

RUN sed -i 's|http://deb.debian.org/debian-security|http://archive.debian.org/debian-security|g' /etc/apt/sources.list \
    && sed -i '/bullseye-updates/d' /etc/apt/sources.list \
    && apt-get update -o Acquire::Check-Valid-Until=false \
    && apt-get install -y --no-install-recommends netcat-openbsd wget postgresql-client \
    && rm -rf /var/lib/apt/lists/*

RUN wget -q https://jdbc.postgresql.org/download/postgresql-42.7.3.jar \
        -O /opt/hive/lib/postgresql-42.7.3.jar \
    && cp /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.1.0.jar /opt/hive/lib/ \
    && cp /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.271.jar /opt/hive/lib/

COPY conf/metastore-site.xml /opt/hive/conf/hive-site.xml
COPY start-metastore.sh /opt/start-metastore.sh
USER hive
ENTRYPOINT ["sh", "/opt/start-metastore.sh"]
