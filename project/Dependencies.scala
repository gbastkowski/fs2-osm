import sbt._

object Versions {
  val doobie                              = "1.0.0-RC12"
  val embeddedPostgres                    = "1.1.3"
  val fs2                                 = "3.16.0"
  val log4j                               = "2.26.1"
  val log4jScala                          = "13.1.0"
  val opentelemetry                       = "1.68.0"
  val opentelemetryAlpha                  = "1.68.0-alpha"
  val opentelemetryJavaagent              = "2.27.0"
  val opentelemetryRuntimeTelemetryJava17 = "2.27.0-alpha"
  val otel4s                              = "1.2.0"
  val postgisJdbc                         = "2025.1.1"
  val pureconfig                          = "0.17.11"
  val scala                               = "3.10.1"
  val scopt                               = "4.2.0"
  val sttp                                = "3.11.0"
  val weaver                              = "0.8.4"
}

object Dependencies {
  val doobie = Seq(
    "org.tpolecat"                     %% "doobie-core"                               % Versions.doobie,
    "org.tpolecat"                     %% "doobie-hikari"                             % Versions.doobie,
    "org.tpolecat"                     %% "doobie-postgres"                           % Versions.doobie,
    "org.tpolecat"                     %% "doobie-postgres-circe"                     % Versions.doobie,
    "net.postgis"                       % "postgis-jdbc"                              % Versions.postgisJdbc,
    "net.postgis"                       % "postgis-jdbc-jts"                          % Versions.postgisJdbc)

  val embeddedPostgres = Seq(
    "com.opentable.components"          % "otj-pg-embedded"                           % Versions.embeddedPostgres)

  val fs2 = Seq(
    "co.fs2"                           %% "fs2-core"                                  % Versions.fs2,
    "co.fs2"                           %% "fs2-io"                                    % Versions.fs2)

  val logging = Seq(
    "org.apache.logging.log4j"          % "log4j-core"                                % Versions.log4j,
    "org.apache.logging.log4j"          % "log4j-jul"                                 % Versions.log4j,
    "org.apache.logging.log4j"          % "log4j-slf4j2-impl"                         % Versions.log4j,
    "org.apache.logging.log4j"         %% "log4j-api-scala"                           % Versions.log4jScala)

  val otelCore = Seq(
    "org.typelevel"                    %% "otel4s-core"                               % Versions.otel4s)

  val otelJava = Seq(
    // the SDK builds its config through the incubator at runtime; otel4s pulls in an
    // old 1.61.0-alpha that still expects io.opentelemetry.api.internal.ConfigUtil
    "io.opentelemetry"                  % "opentelemetry-api-incubator"               % Versions.opentelemetryAlpha,
    "io.opentelemetry"                  % "opentelemetry-exporter-logging"            % Versions.opentelemetry,
    "io.opentelemetry"                  % "opentelemetry-exporter-otlp"               % Versions.opentelemetry,
    "io.opentelemetry"                  % "opentelemetry-exporter-prometheus"         % Versions.opentelemetryAlpha,
    "io.opentelemetry.javaagent"        % "opentelemetry-javaagent"                   % Versions.opentelemetryJavaagent,
    "io.opentelemetry"                  % "opentelemetry-sdk-extension-autoconfigure" % Versions.opentelemetry,
    "io.opentelemetry.instrumentation"  % "opentelemetry-runtime-telemetry-java17"    % Versions.opentelemetryRuntimeTelemetryJava17,
    "org.typelevel"                    %% "otel4s-oteljava"                           % Versions.otel4s)

  val pureconfig = Seq(
    "com.github.pureconfig"            %% "pureconfig-core"                           % Versions.pureconfig,
    "com.github.pureconfig"            %% "pureconfig-cats"                           % Versions.pureconfig,
    "com.github.pureconfig"            %% "pureconfig-cats-effect"                    % Versions.pureconfig)

  val scopt = Seq(
    "com.github.scopt"                 %% "scopt"                                     % Versions.scopt)

  val sttp = Seq(
     "com.softwaremill.sttp.client3"   %% "fs2"                                       % Versions.sttp)

  val weaver = Seq(
    "com.disneystreaming"              %% "weaver-cats"                               % Versions.weaver,
    "com.disneystreaming"              %% "weaver-scalacheck"                         % Versions.weaver)
}
