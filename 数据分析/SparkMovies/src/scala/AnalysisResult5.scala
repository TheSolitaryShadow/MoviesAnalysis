
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._


object AnalysisResult5 {
  def main(args: Array[String]): Unit = {
    
    // 创建spark对象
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

    // SparkSql数据分析
    val actorAverageScoreData = spark.sql(
      """
        |select actor as name, round(avg(cast(`评分` as double)), 1) as value
        |from(
        |     select element as actor, `评分`
        |     from movies lateral view explode(split(`主演`, ',')) t as element
        |)subquery
        |group by actor order by value desc
        |""".stripMargin)

    actorAverageScoreData.show()

    

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useUnicode=true&characterEncoding=utf8&useSSL=false"
    actorAverageScoreData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part5", connectionProperties)
  
  }
}
