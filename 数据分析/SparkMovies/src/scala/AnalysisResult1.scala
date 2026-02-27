import org.apache.spark.sql.{SaveMode, SparkSession}

object AnalysisResult1 {
  def main(args: Array[String]): Unit = {
    // 创建SparkSession
    val spark = SparkSession.builder()
      .appName("movies")
      .master("local[*]") // 或者使用集群模式
      .getOrCreate()

    // 读取数据
    val data = spark.read.format("csv")
      .option("header", "true")
      .load("hdfs://localhost:9000/user/hadoop/data.csv")

    // 创建临时表
    data.createTempView("movies")

    // 数据分析
 	 val analysisData = spark.sql(
 	 """
    	|SELECT SUBSTR(`上映日期`, 1, 4) AS name, COUNT(*) AS value
   	 |FROM movies
   	 |WHERE `上映日期` IS NOT NULL
    	|GROUP BY SUBSTR(`上映日期`, 1, 4)
    	|ORDER BY value DESC
    	|""".stripMargin)
	analysisData.show()

    // 将结果保存到MySQL数据库（如果需要）
    val connectionProperties = new java.util.Properties()
    connectionProperties.setProperty("user", "root")
    connectionProperties.setProperty("password", "123456")
    connectionProperties.setProperty("driver", "com.mysql.jdbc.Driver")
    val jdbcUrl = "jdbc:mysql://localhost:3306/db_spark_movie?useSSL=false"
    analysisData.write.mode(SaveMode.Append).jdbc(jdbcUrl, "part1", connectionProperties)
  }
}
