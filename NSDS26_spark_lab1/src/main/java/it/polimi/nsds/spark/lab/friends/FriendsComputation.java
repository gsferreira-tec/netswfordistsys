package it.polimi.nsds.spark.lab.friends;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import static org.apache.spark.sql.functions.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Implement an iterative algorithm that implements the transitive closure of friends
 * (people that are friends of friends of ... of my friends).
 *
 * Set the value of the flag useCache to see the effects of caching.
 */
public class FriendsComputation {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        // final String master = args.length > 0 ? args[0] : "local[4]";
        // final String filePath = args.length > 1 ? args[1] : "./";
        final String master = args.length > 0 ? args[0] : "spark://localhost:7077";
        final String filePath = args.length > 1 ? args[1] : "/tmp/input/";
        final String appName = useCache ? "FriendsCache" : "FriendsNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> fields = new ArrayList<>();
        fields.add(DataTypes.createStructField("person", DataTypes.StringType, false));
        fields.add(DataTypes.createStructField("friend", DataTypes.StringType, false));
        final StructType schema = DataTypes.createStructType(fields);

        final Dataset<Row> input = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(schema)
                .csv(filePath + "files/friends/friends.csv");
        
        input.show();

        // TODO

        long oldFriends = 0;
        long newFriends = input.count();
        Dataset<Row> allFriends = input;

        // allFriends.show();
        
        while(oldFriends < newFriends) {
            
            oldFriends = newFriends;
            
            Dataset<Row> findFriends = input.as("input")
            .join(allFriends.as("allFriends"), col("input.friend").equalTo(col("allFriends.person")))
            .select("input.person", "allFriends.friend");
            // findFriends.show();
            
            allFriends = allFriends
            .union(findFriends.as("findFriends"))
            .distinct();
            
            // allFriends.show();
            if(useCache) allFriends.cache();
            
            newFriends = allFriends.count();
        }
        
        allFriends.show();

        spark.close();
    }
}
