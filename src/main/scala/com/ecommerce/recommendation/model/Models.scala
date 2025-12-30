package com.ecommerce.recommendation.model

case class User(
  userId: Int,
  age: Int,
  gender: String,
  location: String,
  signupDate: String
)

case class Product(
  productId: Int,
  name: String,
  category: String,
  price: Double,
  brand: String,
  rating: Double
)

case class Interaction(
  userId: Int,
  productId: Int,
  rating: Double,
  interactionType: String,
  timestamp: String
)

case class Recommendation(
  userId: Int,
  productId: Int,
  score: Double,
  rank: Int
)
