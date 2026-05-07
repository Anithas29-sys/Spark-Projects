package com.project1;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class spark {
    public static void main(String[] args) {
        //Create a session
        SparkSession session = new SparkSession.Builder()
                .appName("CSV to DB")
                .master("local").getOrCreate();
        //Read the file
        Dataset<Row> dataSet = session.read().format("csv"
        ).option("header",true)
                .load("src/main/resources/name_and_comments.txt");

        //Transform the data
        dataSet = dataSet.withColumn("full name",concat(dataSet.col("last_name"),
                lit(","),dataSet.col("first_name"))).filter(dataSet.col("comment").rlike("\\d+"))
                .orderBy(dataSet.col("last_name").asc());
        //print
        dataSet.show();
    }
}
