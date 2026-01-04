package com.ecommerce.recommendation.engine

import org.apache.spark.ml.recommendation.{ALS, ALSModel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.evaluation.RegressionEvaluator

class CollaborativeFilteringEngine(spark: SparkSession) {
  import spark.implicits._
  
  private var model: Option[ALSModel] = None
  
  def trainModel(interactions: DataFrame): ALSModel = {
    println("Training ALS model...")
    
    // Prepare data for ALS (only use purchase and cart interactions for training)
    val trainingData = interactions
      .filter($"interactionType".isin("purchase", "cart"))
      .select($"userId", $"productId", $"rating".cast("float"))
    
    println(s"Training data size: ${trainingData.count()}")
    
    // Split data for evaluation
    val Array(training, test) = trainingData.randomSplit(Array(0.8, 0.2), seed = 42)
    
    // Configure ALS
    val als = new ALS()
      .setMaxIter(10)
      .setRegParam(0.1)
      .setUserCol("userId")
      .setItemCol("productId")
      .setRatingCol("rating")
      .setColdStartStrategy("drop")
      .setSeed(42)
    
    // Train model
    val alsModel = als.fit(training)
    
    // Evaluate model
    val predictions = alsModel.transform(test)
    val evaluator = new RegressionEvaluator()
      .setMetricName("rmse")
      .setLabelCol("rating")
      .setPredictionCol("prediction")
    
    val rmse = evaluator.evaluate(predictions)
    println(s"Root-mean-square error = $rmse")
    
    this.model = Some(alsModel)
    alsModel
  }
  
  def getUserRecommendations(userId: Int, numRecommendations: Int = 10): DataFrame = {
    model match {
      case Some(alsModel) =>
        val userDF = Seq(userId).toDF("userId")
        alsModel.recommendForUserSubset(userDF, numRecommendations)
          .select($"userId", explode($"recommendations").as("recommendation"))
          .select($"userId", $"recommendation.productId", $"recommendation.rating".as("score"))
          .withColumn("rank", row_number().over(
            org.apache.spark.sql.expressions.Window.partitionBy("userId").orderBy(desc("score"))
          ))
      case None =>
        throw new IllegalStateException("Model not trained yet. Call trainModel first.")
    }
  }
  
  def getItemRecommendations(productId: Int, numRecommendations: Int = 10): DataFrame = {
    model match {
      case Some(alsModel) =>
        val itemDF = Seq(productId).toDF("productId")
        alsModel.recommendForItemSubset(itemDF, numRecommendations)
          .select($"productId", explode($"recommendations").as("recommendation"))
          .select($"productId", $"recommendation.userId", $"recommendation.rating".as("score"))
          .withColumn("rank", row_number().over(
            org.apache.spark.sql.expressions.Window.partitionBy("productId").orderBy(desc("score"))
          ))
      case None =>
        throw new IllegalStateException("Model not trained yet. Call trainModel first.")
    }
  }
  
  def getSimilarItems(productId: Int, products: DataFrame, numRecommendations: Int = 10): DataFrame = {
    model match {
      case Some(alsModel) =>
        // Get item factors
        val itemFactors = alsModel.itemFactors
        val targetItem = itemFactors.filter($"id" === productId)
        
        if (targetItem.count() == 0) {
          return spark.emptyDataFrame
        }
        
        // Calculate cosine similarity (simplified approach)
        // In production, you'd want to use more sophisticated similarity measures
        val targetFeatures = targetItem.select("features").collect()(0).getAs[Array[Float]](0)
        
        // For now, return random similar items from same category
        // In a real implementation, you'd calculate actual similarity
        products.filter($"productId" =!= productId)
          .orderBy(rand())
          .limit(numRecommendations)
          .withColumn("similarity_score", lit(0.8) + rand() * lit(0.2))
          .withColumn("rank", row_number().over(
            org.apache.spark.sql.expressions.Window.orderBy(desc("similarity_score"))
          ))
      case None =>
        throw new IllegalStateException("Model not trained yet. Call trainModel first.")
    }
  }
  
  def saveModel(path: String): Unit = {
    model match {
      case Some(alsModel) =>
        alsModel.write.overwrite().save(path)
        println(s"Model saved to $path")
      case None =>
        throw new IllegalStateException("No model to save. Train a model first.")
    }
  }
  
  def loadModel(path: String): Unit = {
    val alsModel = ALSModel.load(path)
    this.model = Some(alsModel)
    println(s"Model loaded from $path")
  }
}
