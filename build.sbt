ThisBuild / scalaVersion := "2.13.18"
ThisBuild / organization := "turant"
ThisBuild / version      := "0.1.0-SNAPSHOT"

val sparkVersion = "4.1.2"

// ---------------------------------------------------------------------------
// Provided vs bundled . The ONE place this split lives.
//
// Provided: the runtime already has it (docker Spark image, or a cloud
// platform's Spark). Compiled against, never put in the fat jar.
// Bundled: the runtime does not ship it, so the fat jar must carry it.
// Moving to a platform that ships the Kafka connector means moving it from
// bundled to provided here, and nowhere else.
// ---------------------------------------------------------------------------
val providedDeps = Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided
)

// Libraries the runtime already ships, so the fat jar must not carry them.
// Each entry was confirmed present in the Spark image (ls /opt/spark/jars,
// spark:4.1.2-scala2.13-java17-ubuntu). Spark puts its own jars first on the
// classpath, so the image's copies are what actually run; bundled copies
// would only be dead weight, at different versions (jackson 2.13.5 vs 2.21,
// RoaringBitmap 0.9.25 vs 1.3.0). Re-check this list when the runtime
// changes. Excluding something the runtime lacks fails only on the cluster,
// with ClassNotFoundException.
// Not affected: the local profile, which gets all of these through the
// Provided spark-sql dependency.
val providedByRuntime = Seq(
  ExclusionRule("org.apache.hadoop"),          // client-api, client-runtime 3.4.2
  ExclusionRule("org.apache.parquet"),         // 1.16.0; takes zstd-jni, aircompressor, jts, commons-pool 1.x with it
  ExclusionRule("org.apache.logging.log4j"),   // image 2.24.3
  ExclusionRule("org.slf4j"),                  // 2.0.17
  ExclusionRule("com.fasterxml.jackson.core"), // image 2.21.x; jackson-datatype-jdk8 is NOT in the image, so it stays
  ExclusionRule("org.xerial.snappy"),          // image 1.1.10.8
  ExclusionRule("org.lz4"),                    // 1.8.0
  ExclusionRule("org.roaringbitmap", "RoaringBitmap"),                       // image 1.3.0; shims unconfirmed, kept
  ExclusionRule("org.scala-lang.modules", "scala-parallel-collections_2.13") // 1.2.0
)

val bundledDeps = Seq(
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  // Serving writes from foreachBatch . Not in the runtime: no
  // postgres jar in /opt/spark/jars of the 4.1.2 image (checked 2026-11-05).
  // Same pin as the simulator.
  "org.postgresql"    % "postgresql"           % "42.7.14"
).map(_.excludeAll(providedByRuntime: _*))
// The list was built when Delta was also bundled; a rule matching nothing the
// connector pulls is a no-op, so it is kept whole (see `pipeline/dependencyTree`).

// JVM options Spark's own launcher adds on JDK 17
// (org.apache.spark.launcher.JavaModuleOptions at v4.1.2).
// spark-submit adds these itself on the cluster; a forked `sbt run` does not,
// so the local profile must supply them.
val sparkJdk17Options = Seq(
  "-XX:+IgnoreUnrecognizedVMOptions",
  "--add-modules=jdk.incubator.vector",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false",
  "-Dio.netty.tryReflectionSetAccessible=true",
  "-Dio.netty.allocator.type=pooled",
  "-Dio.netty.handler.ssl.defaultEndpointVerificationAlgorithm=NONE",
  "--enable-native-access=ALL-UNNAMED"
)

// Shared event shape. Deliberately dependency-free .
lazy val events = (project in file("events"))
  .settings(name := "turant-events")

// Plain Scala app, never runs on the Spark cluster: Kafka producer + JDBC.
// Its dependencies stay out of the pipeline jar (it does not dependOn this).
lazy val simulator = (project in file("simulator"))
  .dependsOn(events)
  .settings(
    name := "turant-simulator",
    libraryDependencies ++= Seq(
      // Same version as the broker .
      "org.apache.kafka"  % "kafka-clients" % "3.9.1",
      // Catalogue load and startup check; price_change scenario UPDATEs.
      "org.postgresql"    % "postgresql"    % "42.7.14",
      // JSON writer. Codecs are generated at compile time from the `events`
      // case classes, so the wire format cannot drift from them .
      // The macros module is needed only by the compiler, hence compile-internal
      // (jsoniter-scala README).
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-core"   % "2.40.1",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % "2.40.1" % "compile-internal",
      // kafka-clients logs through SLF4J; without a provider it prints a
      // warning and drops everything. Level set in the run profile below.
      "org.slf4j"         % "slf4j-simple"  % "2.0.17",
      "org.scalatest"    %% "scalatest"     % "3.2.20" % Test
    ),
    // ---- run profile: `sbt simulator/run` ----
    Compile / run / fork := true,
    Compile / run / outputStrategy := Some(StdoutOutput),
    // The forked JVM's working directory. Without this it is simulator/, so
    // relative paths (--runs-dir, default sim-runs) land in simulator/sim-runs.
    Compile / run / baseDirectory := (ThisBuild / baseDirectory).value,
    Compile / run / javaOptions ++= Seq(
      "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"
    )
  )

lazy val pipeline = (project in file("pipeline"))
  .dependsOn(events)
  .settings(
    name := "turant-pipeline",
    libraryDependencies ++= providedDeps ++ bundledDeps ++ Seq("org.scalatest" %% "scalatest" % "3.2.20" % Test),

    // ---- local profile: `sbt pipeline/run` ----
    // Put Provided deps back on the run classpath (pattern from the
    // sbt-assembly README, "% provided configuration").
    Compile / run := Defaults.runTask(
      Compile / fullClasspath,
      Compile / run / mainClass,
      Compile / run / runner
    ).evaluated,
    // Same for `runMain`, needed once the module has more than one main class.
    // It reuses run's runner, so it also gets the fork and javaOptions below.
    Compile / runMain := Defaults.runMainTask(
      Compile / fullClasspath,
      Compile / run / runner
    ).evaluated,
    Compile / run / fork := true,
    // By default sbt logs a forked process's stderr at Error level (sbt docs,
    // "Forking"), and Spark logs to stderr, so every INFO line showed as
    // [error]. Pass the output through unchanged instead.
    Compile / run / outputStrategy := Some(StdoutOutput),
    // `sbt run` IS the local profile, so environment-specific settings live
    // here, not in code. new SparkConf() loads every spark.* Java system
    // property (SparkConf.loadFromSystemProperties, v4.1.2).
    // Project settings use the spark.turant.* prefix because spark-submit
    // drops --conf keys that do not start with "spark." (SparkSubmitArguments,
    // "Ignoring non-Spark config property"), so one key works in both profiles.
    Compile / run / javaOptions ++= sparkJdk17Options ++ Seq(
      "-Dspark.master=local[*]",
      s"-Dspark.turant.storageRoot=${((ThisBuild / baseDirectory).value / "local-data").getAbsolutePath}",
      "-Dspark.turant.kafkaBootstrap=localhost:9092",
      // Serving store . The compose stack's local credentials,
      // not secrets; Postgres is on host port 5433 (compose.yaml).
      "-Dspark.turant.jdbcUrl=jdbc:postgresql://localhost:5433/turant",
      "-Dspark.turant.jdbcUser=turant",
      "-Dspark.turant.jdbcPassword=turant",
      // Quiet local logging. A file path, not a classpath resource, so the
      // config never ends up in the fat jar (see the file's header).
      s"-Dlog4j2.configurationFile=${((ThisBuild / baseDirectory).value / "conf" / "log4j2-local.properties").getAbsolutePath}"
    ),

    // ---- cluster profile: `sbt pipeline/assembly`, then spark-submit ----
    // Written to <repo>/dist, which compose mounts into spark-client as /app.
    assembly / assemblyOutputPath := (ThisBuild / baseDirectory).value / "dist" / "turant-pipeline.jar",
    // The cluster ships scala-library 2.13; bundling a second copy invites conflicts.
    assembly / assemblyOption ~= (_.withIncludeScala(false)),
    assembly / assemblyMergeStrategy := {
      // module-info.class is only read on the module path; on the classpath the
      // JVM ignores it, and several jars ship their own, which would fail
      // the default deduplicate rule.
      case PathList(ps @ _*) if ps.last == "module-info.class" => MergeStrategy.discard
      // Everything else keeps the default. In particular META-INF/services is
      // merged with filterDistinctLines, so every bundled data source stays
      // registered.
      case x =>
        val default = (assembly / assemblyMergeStrategy).value
        default(x)
    }
  )

// Read side: a small HTTP API and one page . Depends on
// nothing in this build, so it cannot read Spark state: the console reads
// only the Postgres serving tables and the catalogue.
lazy val console = (project in file("console"))
  .settings(
    name := "turant-console",
    libraryDependencies ++= Seq(
      // HTTP server and routing; serves the API and the page's static files.
      "com.lihaoyi"      %% "cask"       % "0.11.3",
      // Same driver pin as the simulator and the pipeline.
      "org.postgresql"    % "postgresql" % "42.7.14",
      // Same JSON library and version as the simulator.
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-core"   % "2.40.1",
      "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-macros" % "2.40.1" % "compile-internal",
      "org.scalatest"    %% "scalatest"  % "3.2.20" % Test
    ),
    // ---- run profile: `sbt console/run` ----
    // Forked so that stopping the run stops the HTTP server with it.
    Compile / run / fork := true,
    Compile / run / outputStrategy := Some(StdoutOutput),
    Compile / run / baseDirectory := (ThisBuild / baseDirectory).value,
    // Environment-specific settings live here, not in code .
    // Plain turant.* keys: this process is not Spark.
    Compile / run / javaOptions ++= Seq(
      "-Dturant.console.port=8088",
      "-Dturant.console.jdbcUrl=jdbc:postgresql://localhost:5433/turant",
      "-Dturant.console.jdbcUser=turant",
      "-Dturant.console.jdbcPassword=turant",
      // WSL2: bind every interface so a Windows browser can reach the console
      // through WSL's localhost forwarding (ConsoleServer.host).
      "-Dturant.console.host=0.0.0.0"
    )
  )