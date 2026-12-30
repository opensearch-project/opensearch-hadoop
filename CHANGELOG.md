# CHANGELOG
Inspired from [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)

## [Unreleased]
### Added
- Add system property `opensearch.hadoop.version.check.skip` to bypass multiple JAR version detection ([#753](https://github.com/opensearch-project/opensearch-hadoop/pull/753))
- Add support for Google Managed Service for Apache Spark, including authentication with Google credentials resolved from Application Default Credentials ([#803](https://github.com/opensearch-project/opensearch-hadoop/issues/803))

### Changed
- Migrate sql-40 date handling to `java.time` `Instant`/`LocalDate` ([#794](https://github.com/opensearch-project/opensearch-hadoop/pull/794))

### Fixed
- Fix Spark SQL pushdown of `In`, `LIKE` and `Not` on string fields returning too few rows in non-strict mode ([#825](https://github.com/opensearch-project/opensearch-hadoop/issues/825))
- Write Spark `DateType` values as UTC start of day so the stored date does not shift by the JVM timezone offset on non UTC JVMs ([#798](https://github.com/opensearch-project/opensearch-hadoop/issues/797))

### Dependencies
- Bumps `commons-logging:commons-logging` from 1.3.5 to 1.3.6
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.21.1 to 2.21.3
- Bumps `jakarta.xml.bind:jakarta.xml.bind-api` from 4.0.2 to 4.0.5
- Bumps `com.google.protobuf:protobuf-java` from 4.34.0 to 4.34.1
- Bumps `software.amazon.awssdk:http-client-spi` from 2.42.4 to 2.42.17
- Bumps `commons-codec:commons-codec` from 1.21.0 to 1.22.0
- Bumps `software.amazon.awssdk:identity-spi` from 2.42.18 to 2.44.4
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.20 to 2.21

## [2.0.0]
### Added
- Add support for Amazon OpenSearch Serverless ([#586](https://github.com/opensearch-project/opensearch-hadoop/pull/586))
- Add Apache Spark 4.0 support ([#684](https://github.com/opensearch-project/opensearch-hadoop/pull/684))
- Add dedicated `opensearch.search_after.size` setting for serverless mode page size ([#695](https://github.com/opensearch-project/opensearch-hadoop/pull/695))
- Add Apache Spark 3.5 support with dedicated opensearch-spark-35 module ([#717](https://github.com/opensearch-project/opensearch-hadoop/pull/717))
- Add parallel read support for next-generation OpenSearch Serverless via PIT + Slice ([#783](https://github.com/opensearch-project/opensearch-hadoop/pull/783))

### Changed
- Switched to more reliable OpenSearch Lucene snapshot location ([#597](https://github.com/opensearch-project/opensearch-hadoop/pull/597))
- Make $JAVA8_HOME optional by using Gradle auto-detection and remove unnecessary JDK 8/11 setup from Spark 4.0 CI workflow ([#703](https://github.com/opensearch-project/opensearch-hadoop/pull/703))
- Upgrade to OpenSearch 3.x build-tools and test against OpenSearch 3.5.0 ([#730](https://github.com/opensearch-project/opensearch-hadoop/pull/730))
- Drop JDK 8 support: raise minimum runtime to Java 11, require JDK 21 to build ([#730](https://github.com/opensearch-project/opensearch-hadoop/pull/730))
- Upgrade Hadoop from 3.1.2 to 3.4.3 for JDK 11+ compatibility ([#730](https://github.com/opensearch-project/opensearch-hadoop/pull/730))

### Deprecated

### Removed
- Remove Apache Spark 2.x (sql-20) module support ([#700](https://github.com/opensearch-project/opensearch-hadoop/pull/700))
- Remove unused MultiReaderIterator and multiReader method ([#667](https://github.com/opensearch-project/opensearch-hadoop/pull/667))

### Fixed
- Fixed serverless mode writes failing with 404 on _refresh endpoint ([#692](https://github.com/opensearch-project/opensearch-hadoop/pull/692))
- Fixed opensearch-spark-40 dependency license SHAs and added dependabot config for sql-40 module ([#688](https://github.com/opensearch-project/opensearch-hadoop/pull/688))
- Fixed global refresh when using dynamic index patterns ([#686](https://github.com/opensearch-project/opensearch-hadoop/pull/686))
- Fixed build failures when downloading Apache project dependencies (Hadoop, Hive, Spark) ([#595](https://github.com/opensearch-project/opensearch-hadoop/pull/595))
- Fixed serverless mode SaveMode.Overwrite failing when document count exceeds scroll size ([#693](https://github.com/opensearch-project/opensearch-hadoop/pull/693))
- Fixed RowSerializationEventConverterTest for Spark 3.4+ StructType.toString() format change ([#702](https://github.com/opensearch-project/opensearch-hadoop/pull/702))
- Fixed object fields with `enabled: false` returning empty structs or throwing exceptions when read via the connector ([#715](https://github.com/opensearch-project/opensearch-hadoop/pull/715))
- Fixed SigV4 signing failure on bulk retry after partial success causing `x-amz-content-sha256 invalid` ([#759](https://github.com/opensearch-project/opensearch-hadoop/pull/759))
- Fixed SNI not being set on SSLSocket when using connect timeout, causing TLS handshake failures under BCJSSE ([#781](https://github.com/opensearch-project/opensearch-hadoop/pull/781))

### Security

### Dependencies
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.17.2 to 2.21.1
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.17.2 to 2.21
- Bumps `io.netty:netty-all` from 4.1.112.Final to 4.2.10.Final
- Bumps `commons-codec:commons-codec` from 1.17.1 to 1.21.0
- Bumps `com.google.protobuf:protobuf-java` from 4.28.2 to 4.34.0
- Bumps `commons-logging:commons-logging` from 1.3.4 to 1.3.6
- Bumps Spark3 version from 3.2.4 to 3.4.4 ([#551](https://github.com/opensearch-project/opensearch-hadoop/pull/551))
- Bumps Scala2.12 version from 2.12.8 to 2.12.20 ([#551](https://github.com/opensearch-project/opensearch-hadoop/pull/551))
- Bumps Scala2.13 version from 2.13.6 to 2.13.16 ([#551](https://github.com/opensearch-project/opensearch-hadoop/pull/551))
- Bumps `org.opensearch.gradle:build-tools` from 2.11.1 to 2.19.0 ([#557](https://github.com/opensearch-project/opensearch-hadoop/pull/557))
- Bumps `org.slf4j:slf4j-api` from 2.0.16 to 2.0.17
- Bumps `com.fasterxml.jackson.module:jackson-module-scala_2.12` from 2.16.1 to 2.19.1
- Bumps AWS SDK from AWS SDK v1 `com.amazonaws:aws-java-sdk-bundle` 1.12.783 to AWS SDK v2 2.31.59 ([#594](https://github.com/opensearch-project/opensearch-hadoop/pull/594))
- Bumps `com.gradleup.shadow` from 8.3.6 to 9.3.2
- Bumps `software.amazon.awssdk:sdk-core` from 2.31.59 to 2.41.25
- Bumps `software.amazon.awssdk:regions` from 2.31.78 to 2.39.6
- Bumps `software.amazon.awssdk:auth` from 2.34.5 to 2.42.0
- Bumps `software.amazon.awssdk:utils` from 2.38.2 to 2.42.4
- Bumps `software.amazon.awssdk:http-client-spi` from 2.39.6 to 2.40.3

## [1.3.0]
### Added
- Added basic support for HTTP compression when writing to OpenSearch ([#451](https://github.com/opensearch-project/opensearch-hadoop/pull/451))
- Added support for k-nn vectors ([#424](https://github.com/opensearch-project/opensearch-hadoop/pull/489))

### Removed
- Removed obsolete backported classes for Jackson 1.5 support ([#471](https://github.com/opensearch-project/opensearch-hadoop/pull/471))

### Fixed
- Remove unnecessary outputCommitter setting ([#465](https://github.com/opensearch-project/opensearch-hadoop/pull/465))

### Dependencies
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.17.0 to 2.17.2
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.17.0 to 2.17.2
- Bumps `commons-logging:commons-logging` from 1.3.1 to 1.3.4
- Bumps `com.google.protobuf:protobuf-java` from 4.26.1 to 4.28.2
- Bumps `io.netty:netty-all` from 4.1.109.Final to 4.1.112.Final
- Bumps `jakarta.servlet:jakarta.servlet-api` from 6.0.0 to 6.1.0
- Bumps `commons-codec:commons-codec` from 1.17.0 to 1.17.1
- Bumps `org.slf4j:slf4j-api` from 2.0.13 to 2.0.16

## [1.2.0]
### Changed
- Changes invalid request exception messages to always be detailed ([#438](https://github.com/opensearch-project/opensearch-hadoop/pull/438))

### Fixed
- Fixes AWS SigV4 signing of `POST` requests with empty bodies such as scroll ([#443](https://github.com/opensearch-project/opensearch-hadoop/pull/443))

### Dependencies
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.16.1 to 2.17.0
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.16.1 to 2.17.0
- Bumps `commons-logging:commons-logging` from 1.3.0 to 1.3.1
- Bumps `com.google.protobuf:protobuf-java` from 3.25.3 to 4.26.1
- Bumps `io.netty:netty-all` from 4.1.107.Final to 4.1.109.Final
- Bumps `org.slf4j:slf4j-api` from 2.0.12 to 2.0.13
- Bumps `commons-codec:commons-codec` from 1.16.1 to 1.17.0

## [1.1.0]
### Changed
- Update Gradle to 8.5 ([#377](https://github.com/opensearch-project/opensearch-hadoop/pull/377), [#386](https://github.com/opensearch-project/opensearch-hadoop/pull/386))

### Fixed
- Corrected the delete by query endpoint to match the OpenSearch API ([#350](https://github.com/opensearch-project/opensearch-hadoop/pull/350))

### Dependencies
- Bumps `com.google.protobuf:protobuf-java` from 3.22.3 to 3.25.3
- Bumps `com.esotericsoftware.kryo:kryo` from 2.21 to 2.24.0
- Bumps `io.netty:netty-all` from 4.1.92.Final to 4.1.107.Final
- Bumps `org.codehaus.woodstox:stax2-api` from 3.1.4 to 4.2.2
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.15.0 to 2.16.1
- Bumps `org.slf4j:slf4j-api` from 1.7.6 to 2.0.12
- Bumps `com.google.code.findbugs:jsr305` from 2.0.1 to 3.0.2
- Bumps `org.apache.htrace:htrace-core4` from 4.1.0-incubating to 4.2.0-incubating
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.15.0 to 2.16.1
- Bumps `org.json4s:json4s-ast_2.10` from 3.2.10 to 3.6.12
- Bumps `org.apache.hadoop.thirdparty:hadoop-shaded-protobuf_3_7` from 1.0.0 to 1.1.1
- Bumps `org.apache.avro:avro` from 1.7.7 to 1.8.2
- Bumps `com.amazonaws:aws-java-sdk-bundle` from 1.12.451 to 1.12.651
- Bumps `commons-codec:commons-codec` from 1.15 to 1.16.1
- Bumps `com.amazonaws:aws-java-sdk-bundle` from 1.12.451 to 1.12.524
- Bumps `commons-logging:commons-logging` from 1.2 to 1.3.0
- Bumps `org.json4s:json4s-jackson_2.12` from 4.0.6 to 4.0.7
- Bumps `com.fasterxml.jackson.module:jackson-module-scala_2.12` from 2.15.2 to 2.16.1

## [1.0.1] - 05/30/2023
### Dependencies
- Bumps `commons-logging:commons-logging` from 1.1.1 to 1.2

### Fixed
- Fixes imports from being thirdparty to local ([#245](https://github.com/opensearch-project/opensearch-java/pull/245))

## [1.0.0] - 05/18/2023
### Added
- Added CHANGELOG and verifier workflow ([65](https://github.com/opensearch-project/opensearch-hadoop/pull/65))
- Added snapshot publication workflow ([218](https://github.com/opensearch-project/opensearch-hadoop/pull/218))
- Added release workflow ([227](https://github.com/opensearch-project/opensearch-hadoop/pull/227))

### Changed
- [Spark Distribution] Default Assemble artifact to Spark 3 ([107](https://github.com/opensearch-project/opensearch-hadoop/pull/107))
- Changed the default deserialization/serialization logic from Object based to JSON based ([154](https://github.com/opensearch-project/opensearch-hadoop/pull/154))

### Fixed
- Restored skipped push down tests ([125](https://github.com/opensearch-project/opensearch-hadoop/pull/125))
- Fixed spark failures due to deserialization failed logic ([219](https://github.com/opensearch-project/opensearch-hadoop/pull/219))

### Dependencies
- Bumps `com.google.guava:guava` from 16.0.1 to 23.0
- Bumps `com.google.guava:guava` from 11.0 to 23.0
- Bumps `commons-codec:commons-codec` from 1.4 to 1.15
- Bumps `com.google.code.findbugs:jsr305` from 2.0.1 to 3.0.2
- Bumps `jakarta.servlet:jakarta.servlet-api` from 4.0.3 to 6.0.0
- Bumps `com.fasterxml.jackson.core:jackson-databind` from 2.7.8 to 2.15.0
- Bumps `commons-httpclient:commons-httpclient` from 3.0.1 to 3.1
- Bumps `org.apache.rat:apache-rat` from 0.13 to 0.15
- Bumps `com.esotericsoftware.kryo:kryo` from 2.21 to 2.24.0
- Bumps `org.codehaus.woodstox:stax2-api` from 3.1.4 to 4.2.1
- Bumps `org.apache.hadoop.thirdparty:hadoop-shaded-protobuf_3_7` from 1.0.0 to 1.1.1
- Bumps `com.fasterxml.jackson.core:jackson-annotations` from 2.6.7 to 2.15.0
- Bumps `org.json4s:json4s-ast_2.10` from 3.2.10 to 3.6.12
- Bumps `commons-logging:commons-logging` from 1.1.1 to 1.2
- Bumps `com.amazonaws:aws-java-sdk-bundle` from 1.12.397 to 1.12.451
- Bumps `org.slf4j:slf4j-api` from 1.7.6 to 1.7.36
- Bumps `com.google.protobuf:protobuf-java` from 2.5.0 to 3.22.3
- Bumps `io.netty:netty-all` from 4.0.29.Final to 4.1.92.Final
- Bumps `jline:jline` from 0.9.94 to 1.0
- Bumps `org.json4s:json4s-jackson_2.12` from 3.2.11 to 4.0.6
- Bumps `org.apache.avro:avro` from 1.7.7 to 1.11.1

[Unreleased]: https://github.com/opensearch-project/opensearch-hadoop/compare/v2.0.0...HEAD
[2.0.0]: https://github.com/opensearch-project/opensearch-hadoop/compare/v1.3.0...v2.0.0
[1.3.0]: https://github.com/opensearch-project/opensearch-hadoop/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/opensearch-project/opensearch-hadoop/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/opensearch-project/opensearch-hadoop/compare/v1.0.1...v1.1.0
[1.0.1]: https://github.com/opensearch-project/opensearch-hadoop/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/opensearch-project/opensearch-hadoop/compare/v7.13.4...v1.0.0