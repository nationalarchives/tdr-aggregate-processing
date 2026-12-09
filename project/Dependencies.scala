import sbt.*

object Dependencies {
  private val circeVersion = "0.14.17"
  private val mockitoScalaVersion = "2.2.4"
  private val awsUtilsVersion = "0.1.345"
  private val tdrCommonUtilsVersion = "0.0.61"

  private val nettyVersion = "4.1.137.Final"  

  lazy val authUtils = "uk.gov.nationalarchives" %% "tdr-auth-utils" % "0.0.311"
  lazy val awsLambdaCore = "com.amazonaws" % "aws-lambda-java-core" % "1.4.1"
  lazy val awsLambdaEvents = "com.amazonaws" % "aws-lambda-java-events" % "3.16.1"

  lazy val circeCore = "io.circe" %% "circe-core" % circeVersion
  lazy val circeGeneric = "io.circe" %% "circe-generic" % circeVersion
  lazy val circeParser = "io.circe" %% "circe-parser" % circeVersion
  lazy val csvParser = "com.github.tototoshi" %% "scala-csv" % "2.0.0"

  lazy val generatedGraphql = "uk.gov.nationalarchives" %% "tdr-generated-graphql" % "0.0.501"
  lazy val graphqlClient = "uk.gov.nationalarchives" %% "tdr-graphql-client" % "0.0.309"

  lazy val logback = "ch.qos.logback" % "logback-classic" % "1.6.8"
  lazy val logstash = "net.logstash.logback" % "logstash-logback-encoder" % "9.0"

  lazy val metadataSchema = "uk.gov.nationalarchives" % "da-metadata-schema_2.13" % "0.0.157"
  lazy val mockitoScala = "org.mockito" %% "mockito-scala" % mockitoScalaVersion
  lazy val mockitoScalaTest = "org.mockito" %% "mockito-scala-scalatest" % mockitoScalaVersion

  lazy val nettyOverrides: Seq[ModuleID] = Seq(
    "netty-buffer",
    "netty-codec",
    "netty-codec-http",
    "netty-codec-http2",
    "netty-common",
    "netty-handler",
    "netty-resolver",
    "netty-transport",
    "netty-transport-classes-epoll",
    "netty-transport-native-unix-common"
  ).map("io.netty" % _ % nettyVersion)

  lazy val parallelCollections = "org.scala-lang.modules" %% "scala-parallel-collections" % "1.3.0"

  lazy val s3Utils = "uk.gov.nationalarchives" %% "s3-utils" % awsUtilsVersion
  lazy val scalaLogging = "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6"
  lazy val scalaTest = "org.scalatest" %% "scalatest" % "3.2.20"
  lazy val snsUtils =  "uk.gov.nationalarchives" %% "sns-utils" % awsUtilsVersion
  lazy val ssmUtils = "uk.gov.nationalarchives" %% "ssm-utils" % awsUtilsVersion
  lazy val stepFunctionUtils = "uk.gov.nationalarchives" %% "stepfunction-utils" % awsUtilsVersion

  lazy val tdrInputs = "uk.gov.nationalarchives" %% "tdr-service-inputs" % tdrCommonUtilsVersion
  lazy val tdrObjectKeyContext = "uk.gov.nationalarchives" %% "tdr-object-key-context" % tdrCommonUtilsVersion
  lazy val tdrStateControl = "uk.gov.nationalarchives" %% "tdr-state-control" % tdrCommonUtilsVersion
  lazy val tdrStatuses = "uk.gov.nationalarchives" %% "tdr-statuses" % tdrCommonUtilsVersion
  lazy val typesafeConfig = "com.typesafe" % "config" % "1.4.10"

  lazy val utf8Validator = "uk.gov.nationalarchives" % "utf8-validator" % "1.2"

  lazy val wiremock = "com.github.tomakehurst" % "wiremock" % "3.0.1"
}
