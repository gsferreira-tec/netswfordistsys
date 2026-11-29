package it.polimi.nsds.spark.lab.bank;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

/**
 * Bank example
 *
 * Input: csv files with list of deposits and withdrawals, having the following
 * schema ("person: String, account: String, amount: Int)
 *
 * Queries
 * Q1. Print the total amount of withdrawals for each person
 * Q2. Print the person with the maximum total amount of withdrawals
 * Q3. Print all the accounts with a negative balance
 * Q4. Print all accounts in descending order of balance
 *
 * The code exemplifies the use of SQL primitives.  By setting the useCache variable,
 * one can see the differences when enabling/disabling cache.
 */
public class Bank {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {
        // final String master = args.length > 0 ? args[0] : "local[4]";
        // final String filePath = args.length > 1 ? args[1] : "./";
        final String master = args.length > 0 ? args[0] : "spark://localhost:7077";
        final String filePath = args.length > 1 ? args[1] : "/tmp/input/";
        final String appName = useCache ? "BankWithCache" : "BankNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");

        final List<StructField> mySchemaFields = new ArrayList<>();
        mySchemaFields.add(DataTypes.createStructField("person", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("account", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("amount", DataTypes.IntegerType, true));
        final StructType mySchema = DataTypes.createStructType(mySchemaFields);

        final Dataset<Row> deposits = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/deposits.csv");

        final Dataset<Row> withdrawals = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/withdrawals.csv");

        // Used in two different queries
        // withdrawals.show();
        // deposits.show();


        // Q1. Total amount of withdrawals for each person
        System.out.println("Total amount of withdrawals for each person");

        
        // TODO
        Dataset<Row> totWithdrawals = withdrawals
            .groupBy("person")
            .agg(sum("amount").as("Withdrawals Total"));
        
        totWithdrawals.show();
        
        // Q2. Person with the maximum total amount of withdrawals
        System.out.println("Person with the maximum total amount of withdrawals");

        final long maxTotal = totWithdrawals.agg(max("Withdrawals Total")).first().getLong(0);
        // System.out.println(maxTotal);

        // The more robust solution
        Dataset<Row> maxWithdrawals = totWithdrawals
            .filter(totWithdrawals.col("Withdrawals Total").equalTo(maxTotal));

        maxWithdrawals.show();

        // Q3 Accounts with negative balance
        System.out.println("Accounts with negative balance");

        // TODO

        // 1st get the total deposits per account (+)
        Dataset<Row> totAccDeposits = deposits
            .groupBy("account")
            .sum("amount")
            .withColumnRenamed("sum(amount)", "Total Deposits");
    
        // totAccDeposits.show();
       
        // 1nd get all the withdrawals per account and make them (-)
        Dataset<Row> totAccWithdrawals = withdrawals
            .groupBy("account")
            .agg(sum("amount").multiply(-1).as("Total Withdrawals"));

        // totAccWithdrawals.show();

        // Now we must create a new dataset with join that will perform the sum of the deposits + withdrawals
        Dataset<Row> AccBalance = totAccDeposits
            .join(totAccWithdrawals, "account", "full_outer")
            .withColumn("balance", coalesce(col("Total Deposits"), lit(0)).plus(coalesce(col("Total Withdrawals"), lit(0))))
            .select("account", "balance");
            
        // AccBalance.show();
        
        Dataset<Row> negAccBalance = AccBalance
            .filter(col("balance").lt(0));
                
        negAccBalance.show();

        // Q4 Accounts in descending order of balance
        System.out.println("Accounts in descending order of balance");

        // TODO
        Dataset<Row> descAccounts = AccBalance
            .orderBy(desc("balance"));

        descAccounts.show();
        
        spark.close();
    }
}