/**
 * 不同年份上映电影数
 */

import org.apache.spark.sql.{SaveMode, SparkSession}



object AnalysisResult7 {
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
    val scoreCountData = spark.sql(
      """
        |select `评分` as name, count(*) as value
        |from movies
        |group by `评分` order by value desc
        |""".stripMargin)

    scoreCountData.show()

    

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    scoreCountData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part7", connectionProperties)
  
  }
}
