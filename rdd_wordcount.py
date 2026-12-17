from pyspark.sql import SparkSession

if __name__ == "__main__":
    spark = SparkSession.builder.appName("WordCount").master("local[*]").getOrCreate()

    sc = spark.sparkContext

    lines = sc.parallelize(["Hello world", "Hello Spark", "Hello PySpark"]).flatMap(lambda line: line.split(" ")).map(lambda word: (word, 1)).reduceByKey(lambda a, b: a + b).collect()

    print(lines)