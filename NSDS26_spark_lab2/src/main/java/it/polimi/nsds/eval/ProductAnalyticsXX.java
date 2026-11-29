package it.polimi.nsds.eval;

/*
 * Group XX
 * Members: A, B, C 
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.*;
import static org.apache.spark.sql.functions.*;

public class ProductAnalyticsXX {

    public static void main(String[] args) throws Exception {

        final String master   = args.length > 0 ? args[0] : "spark://localhost:7077";
        final String filePath = args.length > 1 ? args[1] : "/tmp/input/";

        SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName("ProductAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> products = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(filePath + "input/products.csv");
        // ProductID, Category, Price

        Dataset<Row> historicalPurchases = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(filePath + "input/historicalPurchases.csv");
        // ProductID, Quantity

        // Streaming source: purchasesStream
        Dataset<Row> purchasesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to product IDs and quantities
        purchasesStream = purchasesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(2), lit("P0582"))
                                .when(col("value").mod(10).lt(3), lit("P0112"))
                                .when(col("value").mod(10).lt(5), lit("P0536"))
                                .when(col("value").mod(10).equalTo(6), lit("P0742"))
                                .when(col("value").mod(10).equalTo(8), lit("P0027"))
                                .otherwise(lit("P00" + Math.random() % 100))
                                .alias("Product"),
                        (col("value").mod(5).plus(1)).alias("Quantity")       // 1–5 units
                );

        // ==========================================
        // Q1: Top 5 most purchased products
        // ==========================================
        
        Dataset<Row> q1 = historicalPurchases
                .groupBy("ProductID")
                .agg(sum("Quantity").as("totalQuantity"))
                .orderBy(desc("totalQuantity"))
                .limit(5);
        
        q1.cache();
        q1.show();
        
        // ==========================================
        // Q2: Revenue per (Category, TopProduct)
        // ==========================================

        Dataset<Row> q2 = q1
                .join(products, "ProductID")
                .select(col("Category"), col("ProductID"), col("totalQuantity").multiply(col("Price")).as("totalRevenue"));           
        q2.show();

        // ==========================================
        // Q3: Streaming window for top products
        // ==========================================
        
        Dataset<Row> intermediateStream = q1 
                .join(purchasesStream, q1.col("ProductID").equalTo(purchasesStream.col("Product"))); 

        Dataset<Row> windowed = intermediateStream 
                .groupBy(window(col("timestamp"), "15 seconds", "5 seconds"), col("Product"))
                .agg(sum("Quantity").as("streamQuantity")); 
                
        StreamingQuery q3 = windowed
                .writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", false)
                .start();

        // ==========================================
        // Q4: Difference historical vs streaming
        // ==========================================

        Dataset<Row> diff = intermediateStream
                .groupBy(window(col("timestamp"), "15 seconds", "5 seconds"), col("Product"), col("totalQuantity"))
                .agg(sum("Quantity").as("streamQuantity")) // up to here repeat q3, getting the 1st 4 columns as specified in the output schema in the assignment
                .withColumn("difference", col("totalQuantity").minus(col("streamQuantity"))) // create another column for the difference at the end
                .select(col("window"), col("Product"), col("totalQuantity"), col("streamQuantity"), col("difference")); // select the columns as in the output schema
        
        StreamingQuery q4 = diff // call the streaming query to feed the diff dataset
                .writeStream()
                .outputMode("update")
                .format("console")
                .start();

        spark.streams().awaitAnyTermination(); // do this so that both streaming queries can run at the same time
    }
}
