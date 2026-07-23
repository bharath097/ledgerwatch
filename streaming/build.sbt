name := "ledgerwatch-streaming"
version := "0.1.0"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core"                    % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql"                      % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql-kafka-0-10"           % sparkVersion,
  "org.apache.spark" %% "spark-hive"                     % sparkVersion % "provided",
  "org.scalatest"    %% "scalatest"                      % "3.2.18" % Test
)

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case _                             => MergeStrategy.first
}
