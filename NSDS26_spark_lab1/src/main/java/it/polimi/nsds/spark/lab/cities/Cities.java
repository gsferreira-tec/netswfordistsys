package it.polimi.nsds.spark.lab.cities;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.window;

public class Cities {
    public static void main(String[] args) throws TimeoutException, IOException {
        final String master = args.length > 0 ? args[0] : "spark://localhost:7077";
        final String filePath = args.length > 1 ? args[1] : "/tmp/input/";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName("SparkEval")
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> citiesRegionsFields = new ArrayList<>();
        citiesRegionsFields.add(DataTypes.createStructField("city", DataTypes.StringType, false));
        citiesRegionsFields.add(DataTypes.createStructField("region", DataTypes.StringType, false));
        final StructType citiesRegionsSchema = DataTypes.createStructType(citiesRegionsFields);

        final List<StructField> citiesPopulationFields = new ArrayList<>();
        citiesPopulationFields.add(DataTypes.createStructField("id", DataTypes.IntegerType, false));
        citiesPopulationFields.add(DataTypes.createStructField("city", DataTypes.StringType, false));
        citiesPopulationFields.add(DataTypes.createStructField("population", DataTypes.IntegerType, false));
        final StructType citiesPopulationSchema = DataTypes.createStructType(citiesPopulationFields);

        final Dataset<Row> citiesPopulation = spark
                .read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(citiesPopulationSchema)
                .csv(filePath + "files/cities/cities_population.csv");

        final Dataset<Row> citiesRegions = spark
                .read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(citiesRegionsSchema)
                .csv(filePath + "files/cities/cities_regions.csv");

        // TODO: add code here if necessary

        final Dataset<Row> popCityRegion = citiesPopulation
            .join(citiesRegions, citiesRegions.col("city").equalTo(citiesPopulation.col("city")));

        popCityRegion.cache();

        final Dataset<Row> q1 = popCityRegion
            .groupBy("region")
            .agg(sum("population").as("Population/Region"));
        q1.show();

        System.out.println("Number of cities:" + citiesPopulation.count());
        final Dataset<Row> q2 = popCityRegion
            .groupBy("region")
            .agg(max("population").as("Max Pop. (City) / Region"));

        q2.show();

        // JavaRDD where each element is an integer and represents the population of a city
        JavaRDD<Integer> population = citiesPopulation.toJavaRDD().map(r -> r.getInt(2));
        
        // TODO: add code here to produce the output for query Q3
        
        // System.out.println(population.take(10));
        
        final double largeCities = 1.01;
        final double smallCities = 0.99;
        // System.out.println(largeCities + "  /  " + smallCities);

        long threshold = 100_000_000;
        long totPopulation = population.map(p -> (long) p).reduce((a,b) -> a + b);
        System.out.println("Initial Population in Italy: " + totPopulation);

        int year = 0;
        while(totPopulation < threshold) {
            year++;
            population = population.map(p -> (p < 1000) ? (int) Math.round(p * smallCities) : 
                                                        (int) Math.round(p * largeCities));
                                                        
            population.cache();

            totPopulation = population.map(p -> (long) p).reduce((a,b) -> a + b);                                                        
            System.out.println("Year: " + year + ", total population:" + totPopulation);

        }   

        // Bookings: the value represents the city of the booking
        final Dataset<Row> bookings = spark
                .readStream()
                .format("rate")
                .option("rowsPerSecond", 100)
                .load()
                .withColumn("value", col("value").mod(3500));
            
        final StreamingQuery q4 = bookings
            .join(popCityRegion, bookings.col("value").equalTo(popCityRegion.col("id")))
            .groupBy(col("region"), window(col("timestamp"), "30 seconds" , "5 seconds"))
            .count()
            .writeStream()
            .outputMode("update")
            .format("console")
            .start(); // TODO query Q4

        try {
            q4.awaitTermination();
        } catch (final StreamingQueryException e) {
            e.printStackTrace();
        }

        spark.close();
    }
}