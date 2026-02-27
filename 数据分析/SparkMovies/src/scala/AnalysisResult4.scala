/**
 * 不同年份上映电影数
 */

import org.apache.spark.sql.{SaveMode, SparkSession}


object AnalysisResult4 {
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
    val averageScoreData = spark.sql(
      """
        |select movie_type as name, round(avg(cast(`评分` as double)), 1) as value
        |from(
        |     select element as movie_type, `评分`
        |     from movies lateral view explode(split(`电影类型`, ', ')) t as element
        |)subquery
        |group by movie_type order by value desc
        |""".stripMargin)

    averageScoreData.show()

    
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    averageScoreData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part4", connectionProperties)
  
  }
}
