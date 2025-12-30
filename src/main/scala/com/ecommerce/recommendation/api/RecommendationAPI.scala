package com.ecommerce.recommendation.api

import akka.actor.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model._
import akka.http.scaladsl.server.Directives._
import akka.http.scaladsl.server.Route
import akka.stream.ActorMaterializer
import spray.json.DefaultJsonProtocol._
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport._
import org.apache.spark.sql.SparkSession
import com.ecommerce.recommendation.engine.CollaborativeFilteringEngine
import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.util.{Failure, Success}

// JSON models
case class RecommendationResponse(
  userId: Int,
  productId: Int,
  name: String,
  category: String,
  price: Double,
  score: Double,
  rank: Int
)

case class SimilarItemResponse(
  productId: Int,
  name: String,
  category: String,
  price: Double,
  similarityScore: Double,
  rank: Int
)

case class ErrorResponse(error: String, message: String)

object RecommendationAPI {
  
  // JSON formatters
  implicit val recommendationResponseFormat = jsonFormat7(RecommendationResponse)
  implicit val similarItemResponseFormat = jsonFormat6(SimilarItemResponse)
  implicit val errorResponseFormat = jsonFormat2(ErrorResponse)
  
  def main(args: Array[String]): Unit = {
    implicit val system: ActorSystem = ActorSystem("recommendation-api")
    implicit val materializer: ActorMaterializer = ActorMaterializer()
    implicit val executionContext: ExecutionContextExecutor = system.dispatcher
    
    // Initialize Spark
    val spark = SparkSession.builder()
      .appName("Recommendation API")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    // Load model and data
    val engine = new CollaborativeFilteringEngine(spark)
    try {
      engine.loadModel("models/als-model")
      println("Model loaded successfully")
    } catch {
      case e: Exception =>
        println(s"Failed to load model: ${e.getMessage}")
        println("Please train the model first by running: sbt 'run train'")
        system.terminate()
        return
    }
    
    val products = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/products")
    
    val routes = createRoutes(engine, products, spark)
    
    val bindingFuture = Http().bindAndHandle(routes, "localhost", 8080)
    
    println("Recommendation API server started at http://localhost:8080")
    println("Available endpoints:")
    println("  GET /recommendations/user/{userId}")
    println("  GET /recommendations/similar/{productId}")
    println("  GET /health")
    
    bindingFuture.onComplete {
      case Success(binding) =>
        println(s"Server online at ${binding.localAddress}")
      case Failure(exception) =>
        println(s"Failed to bind HTTP server: ${exception.getMessage}")
        system.terminate()
    }
  }
  
  def createRoutes(
    engine: CollaborativeFilteringEngine, 
    products: org.apache.spark.sql.DataFrame,
    spark: SparkSession
  )(implicit system: ActorSystem): Route = {
    import spark.implicits._
    
    pathPrefix("recommendations") {
      concat(
        path("user" / IntNumber) { userId =>
          get {
            try {
              val recommendations = engine.getUserRecommendations(userId, 10)
              val detailedRecommendations = recommendations
                .join(products, "productId")
                .select("userId", "productId", "name", "category", "price", "score", "rank")
                .orderBy("rank")
                .collect()
                .map(row => RecommendationResponse(
                  row.getAs[Int]("userId"),
                  row.getAs[Int]("productId"),
                  row.getAs[String]("name"),
                  row.getAs[String]("category"),
                  row.getAs[Double]("price"),
                  row.getAs[Double]("score"),
                  row.getAs[Int]("rank")
                ))
              
              complete(detailedRecommendations.toList)
            } catch {
              case e: Exception =>
                complete(StatusCodes.InternalServerError, 
                  ErrorResponse("recommendation_error", e.getMessage))
            }
          }
        },
        path("similar" / IntNumber) { productId =>
          get {
            try {
              val similarItems = engine.getSimilarItems(productId, products, 10)
              val response = similarItems
                .collect()
                .map(row => SimilarItemResponse(
                  row.getAs[Int]("productId"),
                  row.getAs[String]("name"),
                  row.getAs[String]("category"),
                  row.getAs[Double]("price"),
                  row.getAs[Double]("similarity_score"),
                  row.getAs[Int]("rank")
                ))
              
              complete(response.toList)
            } catch {
              case e: Exception =>
                complete(StatusCodes.InternalServerError, 
                  ErrorResponse("similar_items_error", e.getMessage))
            }
          }
        }
      )
    } ~
    path("health") {
      get {
        complete(Map("status" -> "healthy", "service" -> "recommendation-api"))
      }
    } ~
    pathEndOrSingleSlash {
      get {
        complete(HttpEntity(ContentTypes.`text/html(UTF-8)`,
          """
          |<html>
          |<body>
          |<h1>E-commerce Recommendation API</h1>
          |<p>Available endpoints:</p>
          |<ul>
          |<li><a href="/recommendations/user/1">GET /recommendations/user/{userId}</a></li>
          |<li><a href="/recommendations/similar/1">GET /recommendations/similar/{productId}</a></li>
          |<li><a href="/health">GET /health</a></li>
          |</ul>
          |</body>
          |</html>
          """.stripMargin))
      }
    }
  }
}
