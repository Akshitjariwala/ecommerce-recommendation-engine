package com.ecommerce.recommendation

import org.apache.spark.sql.SparkSession
import com.ecommerce.recommendation.data.DataGenerator
import com.ecommerce.recommendation.engine.CollaborativeFilteringEngine
import org.apache.spark.sql.functions._

object RecommendationApp {
  
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("E-commerce Recommendation Engine")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    try {
      val mode = if (args.length > 0) args(0) else "generate"
      
      mode match {
        case "generate" => generateData(spark)
        case "train" => trainModel(spark)
        case "recommend" => 
          val userId = if (args.length > 1) args(1).toInt else 1
          getRecommendations(spark, userId)
        case _ => 
          println("Usage: RecommendationApp [generate|train|recommend] [userId]")
      }
    } finally {
      spark.stop()
    }
  }
  
  def generateData(spark: SparkSession): Unit = {
    println("Generating synthetic e-commerce data...")
    
    val users = DataGenerator.generateUsers(spark, 1000)
    val products = DataGenerator.generateProducts(spark, 500)
    val interactions = DataGenerator.generateInteractions(spark, users, products, 50000)
    
    // Show some statistics
    println("\n=== Data Statistics ===")
    interactions.groupBy("interactionType").count().show()
    interactions.agg(
      avg("rating").as("avg_rating"),
      countDistinct("userId").as("unique_users"),
      countDistinct("productId").as("unique_products")
    ).show()
    
    // Save data
    DataGenerator.saveData(users, products, interactions, "data")
  }
  
  def trainModel(spark: SparkSession): Unit = {
    println("Training recommendation model...")
    
    // Load data from Parquet
    val interactions = spark.read
      .parquet("data/interactions")
      .filter(col("interactionType").isin("purchase", "cart")) // Partition pruning
      .cache() // Cache for multiple operations
    
    // Train model
    val engine = new CollaborativeFilteringEngine(spark)
    val model = engine.trainModel(interactions)
    
    // Save model
    engine.saveModel("models/als-model")
    
    println("Model training completed!")
  }
  
  def getRecommendations(spark: SparkSession, userId: Int): Unit = {
    println(s"Getting recommendations for user $userId...")
    
    // Load data from Parquet
    val products = spark.read
      .parquet("data/products")
    
    // Load model and get recommendations
    val engine = new CollaborativeFilteringEngine(spark)
    engine.loadModel("models/als-model")
    
    val recommendations = engine.getUserRecommendations(userId, 10)
    
    // Join with product details
    val detailedRecommendations = recommendations
      .join(products, "productId")
      .select("userId", "productId", "name", "category", "price", "score", "rank")
      .orderBy("rank")
    
    println(s"\nTop 10 recommendations for user $userId:")
    detailedRecommendations.show(10, truncate = false)
  }
}
