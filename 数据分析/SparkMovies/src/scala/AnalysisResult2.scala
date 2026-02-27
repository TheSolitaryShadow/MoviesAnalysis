import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._

object AnalysisResult2 {
  def main(args: Array[String]): Unit = {
    // 创建 Spark 对象
    val spark = SparkSession.builder()
      .appName("movies")
      .master("local[*]")
      .getOrCreate()

    // 读取数据进行数据分析
    val data = spark.read.format("csv")
      .option("header", "true")
      .load("hdfs://localhost:9000/user/hadoop/data.csv")

    // 创建临时表
    val cleanedData = data.withColumn("主演", regexp_replace(col("主演"), "[^\\p{Punct}\\p{L}]", ""))

    // 创建临时表
    cleanedData.createTempView("movies")

    // SparkSQL 数据分析
    val averageData = spark.sql(
      """
        |select actor as name, count(*) as value
        |from (
        |     select element as actor
        |     from movies lateral view explode(split(`主演`, ',')) t as element
        |) subquery
        |group by actor order by value desc
        |""".stripMargin)

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    averageData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part2", connectionProperties)
  // 创建链接属性对象
  }
}
