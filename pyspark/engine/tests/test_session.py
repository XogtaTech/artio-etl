import pytest

from etl_engine.session import build_session, configured_iceberg_jar, runtime_jar_configuration


def test_a_source_built_iceberg_jar_is_added_before_spark_starts() -> None:
    environ = {"ETL_ENGINE_ICEBERG_JAR": " /opt/iceberg/spark-4.2.jar "}

    assert configured_iceberg_jar(environ) == "/opt/iceberg/spark-4.2.jar"
    assert runtime_jar_configuration([], environ) == {
        "spark.jars": "/opt/iceberg/spark-4.2.jar"
    }


def test_a_source_built_jar_and_maven_iceberg_runtime_are_ambiguous() -> None:
    packages = [
        "org.apache.iceberg:iceberg-spark-runtime-4.2_2.13:1.12.0"
    ]

    with pytest.raises(ValueError, match="cannot be combined"):
        runtime_jar_configuration(
            packages, {"ETL_ENGINE_ICEBERG_JAR": "/opt/iceberg/runtime.jar"}
        )


def test_a_jdbc_timestamp_and_the_filter_on_it_do_not_depend_on_the_host_zone(spark) -> None:
    # The bound of a pushed filter is written in the session's zone (UTC) and a
    # zone-less timestamp is read in the JVM's. On a host in Kolkata the filter
    # left out the rows from 12:00 to 17:30.
    jvm = spark.sparkContext._jvm
    zones = jvm.java.util.TimeZone
    was = zones.getDefault()
    url = "jdbc:derby:memory:zones"
    connection = jvm.java.sql.DriverManager.getConnection(url + ";create=true")
    try:
        statement = connection.createStatement()
        statement.execute("CREATE TABLE EV (ID INT, UPDATED TIMESTAMP)")
        insert = connection.prepareStatement("INSERT INTO EV VALUES (?, ?)")
        for hour in range(24):
            insert.setInt(1, hour)
            insert.setString(2, "2026-06-01 {:02d}:00:00".format(hour))
            insert.execute()

        zones.setDefault(zones.getTimeZone("Asia/Kolkata"))
        session = build_session()
        events = session.read.format("jdbc").options(url=url, dbtable="EV").load()
        rows = (
            events.filter("UPDATED >= '2026-06-01 12:00:00'")
            .selectExpr("ID", "CAST(UPDATED AS STRING)")
            .orderBy("ID")
            .collect()
        )

        assert [tuple(row) for row in rows] == [
            (hour, "2026-06-01 {:02d}:00:00".format(hour)) for hour in range(12, 24)
        ]
    finally:
        zones.setDefault(was)
        connection.close()
