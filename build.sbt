ThisBuild / version      := "0.21.18-SNAPSHOT"
ThisBuild / scalaVersion := "3.9.0" // LTS

ThisBuild / versionScheme := Some("early-semver")

ThisBuild / Test / parallelExecution := false
ThisBuild / Test / logBuffered       := false

Global / parallelExecution := false

// ==========================
// Versions
// ==========================
val avroV = "1.12.2"
val avro4sV = "5.0.15"
val awsV = "2.61.10"
val catsCoreV = "2.13.0"
val catsEffectV = "3.7.2"
val chimneyV = "2.1.3"
val circeV = "0.14.17"
val circeOpticsV = "0.15.1"
val confluentV = "8.4.2"
val kafkaV = "8.4.2-ce"
val cron4sV = "0.8.3"
val docV = "0.1.5"
val doobieV = "1.0.0"
val drosteV = "0.10.0"
val fs2KafkaV = "4.3.0"
val fs2V = "3.16.0"
val guavaV = "33.8.0-jre"
val hadoopV = "3.5.0"
val httpclient5V = "5.7"
val jacksonV = "2.23.1"
val jacksonScalaV = "2.23.1"
val jettyV = "12.1.16"
val http4sV = "0.23.39"
val log4catsV = "2.8.0"
val logbackV = "1.6.10"
val lz4V = "1.17.1"
val metricsV = "4.2.40"
val monocleV = "3.3.0"
val nettyV = "4.2.22.Final"
val otel4sV = "1.3.0"
val parquetV = "1.18.2"
val postgresV = "42.7.15"
val redshiftV = "2.3.1"
val scalapbV = "1.0.0"
val skunkV = "1.0.0"
val sqlServerV = "14.1.1.jre11-preview"
val slf4jV = "2.0.20"
val snappyV = "1.1.10.13"
val testcontainersV = "1.21.4"
val zstdV = "1.6.0-3"

lazy val commonSettings = List(
  organization       := "com.github.chenharryhua",
  evictionErrorLevel := Level.Info,
  resolvers += "Confluent Maven Repo".at("https://packages.confluent.io/maven/"),
  dependencyUpdatesFilter := { _.organization != "org.scala-lang" },
  scalacOptions ++= List(
    "-Wconf:src=src_managed/.*:silent"
  ),

  Test / tpolecatExcludeOptions ++=
    org.typelevel.scalacoptions.ScalacOptions.lintOptions +
      org.typelevel.scalacoptions.ScalacOptions.warnNonUnitStatement,

  Test / classLoaderLayeringStrategy := ClassLoaderLayeringStrategy.Flat,
  Test / fork                        := true,
  Test / javaOptions += "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=mtest",
  Test / baseDirectory := (ThisBuild / baseDirectory).value,

  // scalafix
  semanticdbEnabled           := true,
  semanticdbVersion           := scalafixSemanticdb.revision,
  Compile / scalafixOnCompile := true,
  Test / scalafixOnCompile    := false,
  Compile / scalafixConfig    := Option((ThisBuild / baseDirectory).value / ".scalafix.conf"),
  Test / scalafixConfig       := Option((ThisBuild / baseDirectory).value / ".scalafix-test.conf")
)

val otel4s_override = List(
  "org.typelevel" %% "otel4s-core",
  "org.typelevel" %% "otel4s-core-common",
  "org.typelevel" %% "otel4s-core-trace",
  "org.typelevel" %% "otel4s-core-logs",
  "org.typelevel" %% "otel4s-semconv",
  "org.typelevel" %% "otel4s-semconv-metrics"
).map(_ % otel4sV)

val jackson_override = List(
  "com.fasterxml.jackson.core"       % "jackson-core",
  "com.fasterxml.jackson.core"       % "jackson-databind",
  "com.fasterxml.jackson.datatype"   % "jackson-datatype-jsr310",
  "com.fasterxml.jackson.datatype"   % "jackson-datatype-joda",
  "com.fasterxml.jackson.datatype"   % "jackson-datatype-jdk8",
  "com.fasterxml.jackson.datatype"   % "jackson-datatype-guava",
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-csv",
  "com.fasterxml.jackson.module"     % "jackson-module-parameter-names",
  "com.fasterxml.jackson.jaxrs"      % "jackson-jaxrs-base",
  "com.fasterxml.jackson.jaxrs"      % "jackson-jaxrs-json-provider",
  "com.fasterxml.jackson.module"     % "jackson-module-jaxb-annotations"
).map(_ % jacksonV)

val testLib = List(
  "org.typelevel" %% "cats-effect-testing-scalatest" % "1.8.0",
  "org.typelevel" %% "cats-effect-testkit"           % catsEffectV,
  "org.typelevel" %% "cats-testkit-scalatest"        % "2.1.5",
  "org.typelevel" %% "discipline-scalatest"          % "2.3.0",
  "org.typelevel" %% "discipline-munit"              % "2.0.0",
  "org.typelevel" %% "cats-laws"                     % catsCoreV,
  "org.typelevel" %% "algebra-laws"                  % catsCoreV,
  "org.typelevel" %% "munit-cats-effect"             % "2.2.1",
  "org.scalatest" %% "scalatest"                     % "3.2.20",
  "dev.optics" %% "monocle-law"                      % monocleV,
  "com.47deg" %% "scalacheck-toolbox-datetime"       % "0.7.0",
  "com.github.pathikrit" %% "better-files"           % "3.9.2",
  "io.circe" %% "circe-jawn"                         % circeV
).map(_ % Test)

// ==========================
// Common
// ==========================
lazy val common = (project in file("common"))
  .settings(commonSettings *)
  .settings(name := "nj-common")
  .settings(
    libraryDependencies ++= List(
      "com.github.alonsodomin.cron4s" %% "cron4s-core" % cron4sV,
      "org.typelevel" %% "cats-time"                   % "0.6.0",
      "org.typelevel" %% "squants"                     % "1.8.3",
      "org.typelevel" %% "cats-effect-std"             % catsEffectV,
      "org.typelevel" %% "cats-kernel"                 % catsCoreV,
      "org.typelevel" %% "cats-core"                   % catsCoreV,
      "org.typelevel" %% "kittens"                     % "3.5.0",
      "io.scalaland" %% "chimney"                      % chimneyV,
      "io.higherkindness" %% "droste-core"             % drosteV,
      "co.fs2" %% "fs2-core"                           % fs2V,
      "io.circe" %% "circe-core"                       % circeV,
      "io.circe" %% "circe-optics"                     % circeOpticsV,
      "dev.optics" %% "monocle-macro"                  % monocleV,
      "org.typelevel" %% "scalac-compat-annotation"    % docV, // doc
      "org.scala-js" % "scalajs-library_2.13" % "1.23.0" % Provided, // doc by cron
      // java
      "org.apache.commons" % "commons-lang3" % "3.22.0"
    ) ++ testLib
  )

// ==========================
// Http
// ==========================
lazy val http = (project in file("http"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-http")
  .settings(libraryDependencies ++= List(
    "org.http4s" %% "http4s-circe"  % http4sV,
    "org.http4s" %% "http4s-client" % http4sV,
    // test
    "org.http4s" %% "http4s-dsl"          % http4sV          % Test,
    "org.http4s" %% "http4s-ember-server" % http4sV          % Test,
    "org.http4s" %% "http4s-ember-client" % http4sV          % Test,
    "org.slf4j"                           % "slf4j-reload4j" % slf4jV % Test
  ) ++ testLib)
  .settings(dependencyOverrides ++= otel4s_override)

// ==========================
// Aws
// ==========================
val awsLib = List(
  "software.amazon.awssdk" % "cloudwatch",
  "software.amazon.awssdk" % "secretsmanager",
  "software.amazon.awssdk" % "sqs",
  "software.amazon.awssdk" % "ssm",
  "software.amazon.awssdk" % "sns",
  "software.amazon.awssdk" % "ses",
  "software.amazon.awssdk" % "s3",
  "software.amazon.awssdk" % "appconfigdata"
).map(_ % awsV)

lazy val aws = (project in file("aws"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-aws")
  .settings(
    libraryDependencies ++= List(
      "org.typelevel" %% "log4cats-slf4j"   % log4catsV,
      "org.http4s" %% "http4s-ember-client" % http4sV,
      "org.http4s" %% "http4s-circe"        % http4sV,
      "org.apache.httpcomponents.client5"   % "httpclient5"       % httpclient5V, // Snyk by apache5-client
      "io.netty"                            % "netty-codec"       % nettyV, // Snyk by netty-nio-client
      "io.netty"                            % "netty-codec-http"  % nettyV, // Snyk by netty-nio-client
      "io.netty"                            % "netty-codec-http2" % nettyV // Snyk by netty-nio-client
    ) ++ awsLib ++ testLib
  )

// ==========================
// Date-time
// ==========================
lazy val datetime = (project in file("datetime"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-datetime")
  .settings(
    libraryDependencies ++= List("org.typelevel" %% "cats-parse" % "1.1.0") ++
      testLib
  )

// ==========================
// Guard
// ==========================

lazy val frontend = project.in(file("frontend"))
  .enablePlugins(ScalaJSPlugin)
  .settings(name := "nj-frontend")
  .settings(coverageEnabled := false)
  .settings(
    // Scala.js interop legitimately needs var / asInstanceOf / == that the shared .scalafix.conf
    // DisableSyntax rule forbids, so scalafix is skipped for this module (keeps `scalafixAll` green).
    scalafix / skip                 := true,
    scalaJSUseMainModuleInitializer := true,
    libraryDependencies ++= List(
      "io.circe" %%% "circe-core"      % circeV,
      "io.circe" %%% "circe-jawn"      % circeV,
      "org.scala-js" %%% "scalajs-dom" % "2.8.1",
      "com.raquo" %%% "laminar"        % "17.2.1",
      // test
      "org.scalameta" %%% "munit" % "1.3.7" % Test
    )
  )

lazy val guard = (project in file("guard"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-guard")
  .settings(
    libraryDependencies ++= List(
      "org.http4s" %% "http4s-core"            % http4sV,
      "org.http4s" %% "http4s-dsl"             % http4sV,
      "org.http4s" %% "http4s-ember-server"    % http4sV,
      "org.http4s" %% "http4s-circe"           % http4sV,
      "org.http4s" %% "http4s-scalatags"       % "0.25.4",
      "org.typelevel" %% "otel4s-core-metrics" % otel4sV,
      "org.typelevel" %% "otel4s-core-trace"   % otel4sV,
      // java
      "io.dropwizard.metrics" % "metrics-core" % metricsV,
      "org.slf4j"             % "slf4j-api"    % slf4jV,
      // test
      "org.http4s" %% "http4s-ember-client"        % http4sV           % Test,
      "org.typelevel" %% "otel4s-oteljava-testkit" % otel4sV           % Test,
      "ch.qos.logback"                             % "logback-classic" % logbackV % Test
    ) ++ testLib
  ).settings(dependencyOverrides ++= otel4s_override)
  .settings {
    Compile / resourceGenerators += Def.task {
      val js = (frontend / Compile / fullOptJS).value
      val map = (frontend / Compile / fullOptJS).value.data.getParentFile / (js.data.getName + ".map")
      val targetDir = (Compile / resourceManaged).value / "dashboard"
      val jsOut = targetDir / "nj-frontend.js"
      val mapOut = targetDir / "nj-frontend-opt.js.map"
      IO.createDirectory(targetDir)
      IO.copyFile(js.data, jsOut)
      if (map.exists()) IO.copyFile(map, mapOut)
      List(jsOut, mapOut).filter(_.exists())
    }.taskValue
  }
  .enablePlugins(BuildInfoPlugin)
  .settings(
    buildInfoKeys := Seq[BuildInfoKey](
      ThisBuild / version,
      scalaVersion,
      git.gitHeadCommit,
      git.gitCurrentBranch
    ),
    buildInfoPackage := "com.github.chenharryhua.nanjin.guard.config",
    buildInfoOptions += BuildInfoOption.ToJson
  )

// ==========================
// Observers
// ==========================
lazy val observer_aws = (project in file("observers/aws"))
  .dependsOn(guard)
  .dependsOn(aws)
  .settings(commonSettings *)
  .settings(name := "nj-observer-aws")
  .settings(
    libraryDependencies ++=
      List(
        "org.typelevel" %% "scalac-compat-annotation" % docV // doc
      ) ++ testLib
  )

lazy val observer_kafka = (project in file("observers/kafka"))
  .dependsOn(guard)
  .dependsOn(kafka)
  .settings(commonSettings *)
  .settings(name := "nj-observer-kafka")
  .settings(libraryDependencies ++= testLib)

lazy val observer_database = (project in file("observers/database"))
  .dependsOn(guard)
  .settings(commonSettings *)
  .settings(name := "nj-observer-database")
  .settings(
    libraryDependencies ++= List(
      "org.tpolecat" %% "skunk-core"                % skunkV,
      "org.tpolecat" %% "skunk-circe"               % skunkV,
      "org.typelevel" %% "scalac-compat-annotation" % docV, // doc
      // test
      "org.testcontainers" % "postgresql"      % testcontainersV % Test,
      "org.postgresql"     % "postgresql"      % postgresV       % Test,
      "ch.qos.logback"     % "logback-classic" % logbackV        % Test
    ) ++ testLib
  ).settings(dependencyOverrides ++= otel4s_override)

lazy val observer_teams = (project in file("observers/teams"))
  .dependsOn(guard)
  .settings(commonSettings *)
  .settings(name := "nj-observer-teams")
  .settings(
    libraryDependencies ++= List(
      "org.http4s" %% "http4s-circe"  % http4sV,
      "org.http4s" %% "http4s-client" % http4sV
    ) ++ testLib
  )

lazy val observer_slack = (project in file("observers/slack"))
  .dependsOn(guard)
  .settings(commonSettings *)
  .settings(name := "nj-observer-slack")
  .settings(
    libraryDependencies ++= List(
      "org.http4s" %% "http4s-circe"  % http4sV,
      "org.http4s" %% "http4s-client" % http4sV
    ) ++ testLib
  )

lazy val observer_otel4s = (project in file("observers/otel4s"))
  .dependsOn(guard)
  .settings(commonSettings *)
  .settings(name := "nj-observer-otel4s")
  .settings(
    libraryDependencies ++= List(
      "org.typelevel" %% "otel4s-core-logs"        % otel4sV,
      "org.typelevel" %% "otel4s-oteljava-testkit" % otel4sV % Test
    ) ++ testLib
  ).settings(dependencyOverrides ++= otel4s_override)

lazy val observer_splunk = (project in file("observers/splunk"))
  .dependsOn(guard)
  .settings(commonSettings *)
  .settings(name := "nj-observer-splunk")
  .settings(
    libraryDependencies ++= List(
      "org.http4s" %% "http4s-circe"  % http4sV,
      "org.http4s" %% "http4s-client" % http4sV
    ) ++ testLib
  )

// ==========================
// Database
// ==========================
lazy val database = (project in file("database"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-database")
  .settings(
    libraryDependencies ++= List(
      "org.typelevel" %% "doobie-core"   % doobieV,
      "org.typelevel" %% "doobie-hikari" % doobieV,
      "org.typelevel" %% "doobie-free"   % doobieV,
      // java
      "com.zaxxer" % "HikariCP" % "7.1.0",
      // test
      "com.amazon.redshift"     % "redshift-jdbc42" % redshiftV  % Test,
      "com.microsoft.sqlserver" % "mssql-jdbc"      % sqlServerV % Test,
      "org.postgresql"          % "postgresql"      % postgresV  % Test,
      "ch.qos.logback"          % "logback-classic" % logbackV   % Test
    ) ++ testLib
  )

// ==========================
// Kafka
// ==========================

lazy val kafka = (project in file("kafka"))
  .dependsOn(datetime)
  .settings(commonSettings *)
  .settings(name := "nj-kafka")
  .settings(libraryDependencies ++= List(
    ("org.typelevel" %% "fs2-kafka"             % fs2KafkaV).exclude("org.apache.kafka", "kafka-clients"),
    "io.circe" %% "circe-jawn"                  % circeV,
    "io.circe" %% "circe-optics"                % circeOpticsV,
    "com.sksamuel.avro4s" %% "avro4s-core"      % avro4sV,
    "com.thesamet.scalapb" %% "scalapb-runtime" % scalapbV,
    "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonScalaV,
    // java
    "org.apache.avro"  % "avro"                         % avroV,
    "io.confluent"     % "kafka-protobuf-serializer"    % confluentV,
    "io.confluent"     % "kafka-json-schema-serializer" % confluentV,
    "io.confluent"     % "kafka-avro-serializer"        % confluentV,
    "io.confluent"     % "kafka-schema-registry-client" % confluentV,
    "io.confluent"     % "kafka-schema-serializer"      % confluentV,
    "org.apache.kafka" % "kafka-clients"                % kafkaV,
    "org.apache.kafka" % "kafka-streams"                % kafkaV,
    // test
    "ch.qos.logback"              % "logback-classic" % logbackV % Test,
    "io.circe" %% "circe-generic" % circeV            % Test,
    ("org.apache.kafka" % "kafka-clients" % kafkaV % Test).classifier("test"), // MockAdminClient
    // snyk
    "com.google.guava"     % "guava"             % guavaV, // Snyk by kafka-avro-serializer
    "at.yawk.lz4"          % "lz4-java"          % lz4V, // Snyk by kafka-schema-registry-client
    "org.xerial.snappy"    % "snappy-java"       % snappyV, // Snyk by kafka-schema-registry-client
    "io.github.classgraph" % "classgraph"        % "4.8.202", // Snyk by kafka-json-schema-serializer
    "org.json"             % "json"              % "20261213", // Snyk by kafka-json-schema-serializer
    "io.opentelemetry"     % "opentelemetry-api" % "1.69.1", // Snyk by kafka-client
    "com.github.luben"     % "zstd-jni"          % zstdV, // Snyk by kafka-schema-registry-client
    "org.apache.httpcomponents.client5" % "httpclient5" % httpclient5V // Snyk by kafka-schema-registry-client
  ) ++ testLib)
  .settings(dependencyOverrides ++= jackson_override)
  .settings(Compile / PB.targets := List(scalapb.gen() -> (Compile / sourceManaged).value / "scalapb"))
  .settings(coverageExcludedPackages := "com\\.github\\.chenharryhua\\.nanjin\\.kafka\\.record\\..*")
  .settings {
    Compile / sourceGenerators += Def.task {
      val out = (Compile / sourceManaged).value / "kafka-config"
      val dcp = (Compile / dependencyClasspath).value.files
      KafkaConfigKeysGenerator.generate(out, dcp)
    }.taskValue
  }

// ==========================
// Pipes
// ==========================

lazy val pipes = (project in file("pipes"))
  .dependsOn(common)
  .settings(commonSettings *)
  .settings(name := "nj-pipes")
  .settings(
    libraryDependencies ++= List(
      "co.fs2" %% "fs2-io"                                     % fs2V,
      "io.github.kantan-scala" %% "kantan.csv"                 % "0.12.0",
      "com.indoorvivants" %% "scala-uri"                       % "4.2.0",
      "com.thesamet.scalapb" %% "scalapb-runtime"              % scalapbV,
      "io.circe" %% "circe-jawn"                               % circeV,
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonScalaV,
      // java
      "org.apache.hadoop"  % "hadoop-client" % hadoopV,
      "org.apache.parquet" % "parquet-avro"  % parquetV,
      "org.apache.avro"    % "avro"          % avroV,
      "org.tukaani"        % "xz"            % "1.13",
      "at.yawk.lz4"        % "lz4-java"      % lz4V, // drop-in replacement of org.lz4:lz4-java
      // test
      "io.circe" %% "circe-generic"          % circeV  % Test,
      "org.typelevel" %% "jawn-fs2"          % "2.6.0" % Test,
      "com.sksamuel.avro4s" %% "avro4s-core" % avro4sV % Test,
      // snyk
      "com.google.guava"     % "guava"                  % guavaV, // Snyk by hadoop-client
      "io.airlift"           % "aircompressor"          % "2.0.3", // Snyk by parquet-hadoop
      "io.netty"             % "netty-all"              % nettyV, // Snyk by hadoop-client
      "org.apache.kerby"     % "kerby-asn1"             % "2.1.2", // Snyk by hadoop-client
      "org.apache.commons"   % "commons-configuration2" % "2.15.1", // Snyk by hadoop-client
      "org.eclipse.jetty"    % "jetty-server"           % jettyV, // Snyk by hadoop-client
      "org.eclipse.jetty"    % "jetty-http"             % jettyV, // Snyk by hadoop-client
      "org.eclipse.jetty"    % "jetty-security"         % jettyV, // Snyk by hadoop-client
      "org.eclipse.jetty"    % "jetty-client"           % jettyV, // Snyk by hadoop-client
      "org.bouncycastle"     % "bcprov-jdk18on"         % "1.87", // Snyk by hadoop-client
      "org.apache.zookeeper" % "zookeeper"              % "3.10.0", // Snyk by hadoop-client
      "jakarta.validation"   % "jakarta.validation-api" % "4.0.0-M1", // Snyk by hadoop-client
      "dnsjava"              % "dnsjava"                % "3.7.1", // Snyk by hadoop-client
      "org.xerial.snappy"    % "snappy-java"            % snappyV, // Snyk by hadoop-client
      "com.github.luben"     % "zstd-jni"               % zstdV // Snyk by parquet-avro
    ) ++ testLib
  )
  .settings(dependencyOverrides ++= jackson_override)
  .settings(Test / PB.targets := List(
    scalapb.gen() -> (Test / sourceManaged).value / "scalapb"
  ))

// ==========================
// Example
// ==========================
lazy val example = (project in file("example"))
  .dependsOn(common)
  .dependsOn(datetime)
  .dependsOn(http)
  .dependsOn(aws)
  .dependsOn(pipes)
  .dependsOn(kafka)
  .dependsOn(database)
  .dependsOn(guard)
  .dependsOn(observer_aws)
  .dependsOn(observer_database)
  .dependsOn(observer_kafka)
  .dependsOn(observer_teams)
  .dependsOn(observer_slack)
  .dependsOn(observer_otel4s)
  .dependsOn(observer_splunk)
  .settings(commonSettings *)
  .settings(name := "nj-example")
  .settings(libraryDependencies ++= List(
    "ch.qos.logback" % "logback-classic" % logbackV % Test
  ) ++ testLib)
  .settings(dependencyOverrides ++= otel4s_override)
  .settings(Test / PB.targets := List(
    scalapb.gen() -> (Test / sourceManaged).value / "scalapb"
  ))

// ==========================
// Nanjin
// ==========================
lazy val nanjin =
  (project in file("."))
    .settings(commonSettings *)
    .aggregate(
      common,
      datetime,
      http,
      aws,
      pipes,
      kafka,
      database,
      guard,
      frontend,
      observer_aws,
      observer_database,
      observer_kafka,
      observer_teams,
      observer_slack,
      observer_otel4s,
      observer_splunk
    )
