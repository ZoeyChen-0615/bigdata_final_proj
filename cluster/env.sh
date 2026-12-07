# Source me on the cluster master node. Everything lives under ~/zoeychen_ecom, Hive DB zoeychen_ecom, HBase tables zoeychen_*,
# Kafka topic zoeychen_orders, HDFS /user/hadoop/zoeychen_ecom - nothing else on the shared cluster is touched.
export ECOM_HOME=$HOME/zoeychen_ecom
export PY=$ECOM_HOME/venv/bin/python
export HIVE_DB=zoeychen_ecom
export WAREHOUSE_DIR=hdfs:///user/hadoop/zoeychen_ecom/warehouse
export DATA_DIR=hdfs:///user/hadoop/zoeychen_ecom/raw
export PROCESSED_DIR=$ECOM_HOME/data/processed
export APP_ROOT=$ECOM_HOME
export TABLE_PREFIX=zoeychen_
export HBASE_THRIFT_HOST=localhost
export KAFKA_TOPIC=zoeychen_orders
export KAFKA_BOOTSTRAP=${BS:-}
export MODEL_DIR=hdfs:///user/hadoop/zoeychen_ecom/models/kmeans_pipeline
export PYTHONPATH=$ECOM_HOME:$ECOM_HOME/cluster:${PYTHONPATH:-}
export KAFKA_BIN=$HOME/kafka_2.12-3.9.2/bin
export KAFKA_JARS=$(ls /usr/lib/spark/connector/lib/spark-sql-kafka-0-10_2.12-3.5.8-amzn-0.jar /usr/lib/spark/connector/lib/spark-token-provider-kafka-0-10_2.12-3.5.8-amzn-0.jar | paste -sd,)
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR:-/etc/hadoop/conf}
export CHECKPOINT_DIR=$(hdfs getconf -confKey fs.defaultFS 2>/dev/null | tail -1)/user/hadoop/zoeychen_ecom/checkpoints
