import logging

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json,col
from pyspark.sql.types import StructType, StructField, StringType, DateType

logging.basicConfig(level=logging.INFO)

def create_keyspace(session):
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS spark_streams 
        WITH REPLICATION = {'class' : 'SimpleStrategy', 'replication_factor' : '1'}
    """)
    logging.info("keyspace created successfully!")

def create_table(session):
    session.execute("""
        CREATE TABLE IF NOT EXISTS spark_streams.created_users (
            user_id UUID PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            gender TEXT,
            address TEXT,
            postcode TEXT,
            email TEXT,
            username TEXT,
            dob timestamp,
            phone TEXT,
            registered_date timestamp,
            picture TEXT
            )
    """)

    logging.info("Table created successfully!")

def create_spark_connection():
    s_conn = None
    try:
        s_conn = SparkSession.builder \
                    .appName("SparkStreaming") \
                    .config("spark.jars.packages","com.datastax.spark:spark-cassandra-connector_2.12:3.5.0,"
                                                 "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
                    .config("spark.cassandra.connection.host","localhost") \
                    .config("spark.cassandra.connection.port","9042") \
                    .getOrCreate()

        s_conn.sparkContext.setLogLevel("ERROR")
        logging.info("Spark Connection Created successfully!")
    except Exception as e:
        logging.error(f"Could not create connection due to {e}")

    return s_conn

def create_cassandra_connection():
    cassandra_session = None
    try:
        # connecting to the cassandra cluster
        cluster = Cluster(["localhost"])

        # creating cassandra connection from the cluster
        cassandra_session = cluster.connect()
        logging.info("cassandra session created successfully!")
    except Exception as e:
        logging.error(f"Could not create cassandra connection : {e}")

    return cassandra_session


def connect_to_kafka(spark_con):
    df = None
    try:
        df = spark_con.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers","localhost:9092") \
            .option("subscribe","users_created") \
            .option("startingOffsets","earliest") \
            .load()
        logging.info("kafka dataframe created successfully!")
    except Exception as e:
        logging.warning(f"kafka dataframe could not be created due to : {e}")

    return df

def create_selection_df_from_kafka(df):
    schema = StructType([
        StructField("user_id",StringType(),False),
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("gender", StringType(), False),
        StructField("address", StringType(), False),
        StructField("postcode", StringType(), False),
        StructField("email", StringType(), False),
        StructField("username", StringType(), False),
        StructField("dob", DateType(), False),
        StructField("phone", StringType(), False),
        StructField("registered_date", DateType(), False),
        StructField("picture", StringType(), False)
    ])

    sel = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col('value'),schema).alias("data")).select("data.*")
    return sel


if __name__ == "__main__":
    # creating spark connection
    spark_connection = create_spark_connection()

    if spark_connection is not None:
        # connect to kafka with spark connection
        spark_df = connect_to_kafka(spark_connection)
        print(spark_df)
        selection_df = create_selection_df_from_kafka(spark_df)

        cas_connection = create_cassandra_connection()

        if cas_connection is not None:
            create_keyspace(session=cas_connection)
            create_table(session=cas_connection)

            streaming_query = selection_df.writeStream.format("org.apache.spark.sql.cassandra") \
                                        .option("checkpointLocation", "/tmp/checkpoint") \
                                        .option("keyspace", "spark_streams") \
                                        .option("table", "created_users") \
                                        .start()

            streaming_query.awaitTermination()