// Databricks notebook source
case class WikipediaArticles(title: String, text: String)
object WikipediaRanking{
  
 def occurrencesOfLang(lang: String, rdd: RDD[WikipediaArticles]): Int = {
  rdd.map(article => article.text)
  .filter(article => article.split(" ").contains(lang))
  .collect().length
  }
  def rankLangs(lang: List[String], rdd:RDD[WikipediaArticles]) : List[(String, Int)]={
  lang.map(lang => (lang, occurrencesOfLang(lang, rdd))).sortBy(pair => pair._2).reverse
  } 
  
  def makeIndex(langs: List[String],rdd: RDD[WikipediaArticles]):RDD[(String, Iterable[WikipediaArticles])] = {
    rdd.flatMap(article => langs.filter(lang => article.text.split(" ").contains(lang))
      .map(lang => (lang, article))).groupByKey()
  }
  
  def rankLangsUsingIndex(index: RDD[(String, Iterable[WikipediaArticles])]): List[(String, Int)] = {
    index.map(pair => (pair._1,pair._2.size))
    .sortBy(pair => pair._2)
    .collect()
    .toList.reverse
  }
  
  def rankLangsReduceByKey(langs: List[String], rdd: RDD[WikipediaArticles]): List[(String, Int)] = {
    rdd.flatMap(article => langs
      .filter(lang => article.text.split(" ").contains(lang))
      .map(lang => (lang, 1)))
      .reduceByKey(_ + _)
      .collect()
      .toList
  }
}



// COMMAND ----------

