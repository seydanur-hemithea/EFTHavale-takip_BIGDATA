package com.xbank.bigdata.efthavale.consumer;

import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.util.concurrent.TimeoutException;


public class Application {
    public static void main(String[] args) throws TimeoutException, StreamingQueryException {
        System.setProperty("hadoop.home.dir", "C:\\hadoop-common-2.2.0-bin-master");
        SparkSession sparkSession = SparkSession.builder()
                .master("local[*]")
                .appName("Spark Search Analysis")
                .config("spark.mongodb.write.connection.uri",
                        "mongodb://admin:admin123@mongodb:27017/eticaret.efthavaletakip?authSource=admin")
                .getOrCreate();


        StructType accountSchema = new StructType()
                .add("iban", DataTypes.StringType)
                .add("oid",DataTypes.IntegerType)
                .add("title",DataTypes.StringType);

        StructType infoSchema = new StructType()
                .add("bank",DataTypes.StringType)
                .add("iban",DataTypes.StringType)
                .add("title",DataTypes.StringType);

        StructType schema=new StructType()
                .add("current_ts", DataTypes.StringType)
                .add("balance", DataTypes.IntegerType)
                .add("btype",DataTypes.StringType)
                .add("pid",DataTypes.IntegerType)
                .add("ptype",DataTypes.StringType)
                .add("account",accountSchema)
                .add("info",infoSchema);

       Dataset<Row> loadDS = sparkSession.readStream().format("kafka")
                .option("kafka.bootstrap.servers", "kafka:9092")
                .option("subscribe", "efthavale")
                .load().selectExpr("CAST(value as STRING)");


        Dataset<Row> rawDS = loadDS
                .select(functions.from_json(loadDS.col("value"), schema).as("data"))
                .select("data.*")
                .withColumn("current_ts", functions.to_timestamp(functions.col("current_ts"), "yyyy-MM-dd HH:mm:ss.SSS"));
        Dataset<Row> havaleTypeDS = rawDS.filter(rawDS.col("ptype").equalTo("H"));

        Dataset<Row> volumeDS = havaleTypeDS.groupBy(functions.window(havaleTypeDS.col("current_ts"), "1 minute"),
                        havaleTypeDS.col("btype"))
                .sum("balance");

        volumeDS.writeStream()
                .format("mongodb")
                .option("uri", "mongodb://admin:admin123@mongodb:27017/eticaret.efthavaletakip?authSource=admin")
                .outputMode("complete")
                .option("checkpointLocation", "/opt/spark/work-dir/checkpoint")
                .start()
                .awaitTermination();




    }
}
