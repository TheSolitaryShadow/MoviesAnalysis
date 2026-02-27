/**
 * 不同年份上映电影数
 */

import org.apache.spark.sql.{SaveMode, SparkSession}



object AnalysisResult6 {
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
    data.createTempView("movies")

    // SparkSql数据分析
    val yearAverageScoreData = spark.sql(
      """
        |select year as name, round(avg(cast(`评分` as double)), 1) as value
        |from(
        |     select substr(`上映日期`, 1, 4) as year, `评分`
        |     from movies
        |)subquery
        |group by year order by value desc
        |""".stripMargin)

    yearAverageScoreData.show()

    

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    yearAverageScoreData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part6", connectionProperties)
  
  }
}
