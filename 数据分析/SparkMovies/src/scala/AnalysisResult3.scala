/**
 * 不同年份上映电影数
 */

import org.apache.spark.sql.{SaveMode, SparkSession}


object AnalysisResult3 {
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
    val averageData = spark.sql(
      """
        |select actor as name, count(*) as value
        |from(
        |     select element as actor
        |     from movies lateral view explode(split(`电影类型`, ', ')) t as element
        |)subquery
        |group by actor order by value desc
        |""".stripMargin)

    averageData.show()

    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    averageData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part3", connectionProperties)
  }
}
