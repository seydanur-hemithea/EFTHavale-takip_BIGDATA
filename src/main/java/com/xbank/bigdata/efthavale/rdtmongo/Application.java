package com.xbank.bigdata.efthavale.rdtmongo;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;


public class Application {

    public static void main(String[] args) {
        System.setProperty("hadoop.home.dir", "C:\\hadoop-common-2.2.0-bin-master");

        SparkSession sparkSession = SparkSession.builder()
                .master("local").appName("PostgreSQL To MongoDB")
                .config("spark.mongodb.output.uri","mongodb://hostnumber/eticaret")
                .getOrCreate();

        Dataset<Row> loadDS = sparkSession.read().format("jdbc")
                .option("driver", "org.postgresql.Driver")
                .option("url", "jdbc:postgresql://hostnumber/eticaret")
                .option("dbtable", "public.generated_data")
                .option("user", "admin")
                .option("password", "admin123").load();
        loadDS.show();
        Dataset<Row> rowDataset = loadDS.withColumn("balance", loadDS.col("balance").cast(DataTypes.IntegerType));

        rowDataset.write()
                .format("mongodb")
                .mode("append")
                .option("collection", "generated_data")
                .save();
    }


}