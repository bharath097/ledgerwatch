FROM sbtscala/scala-sbt:eclipse-temurin-11.0.21_9_1.9.7_2.12.18 AS build
WORKDIR /build
COPY build.sbt .
COPY project ./project
COPY src ./src
RUN sbt assembly

FROM apache/spark:3.5.1
WORKDIR /opt/app
COPY --from=build /build/target/scala-2.12/ledgerwatch-streaming-assembly-0.1.0.jar .
