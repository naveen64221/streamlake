import pytest


@pytest.fixture(scope="session")
def spark():
    from streamlake.spark_silver import spark_session

    s = spark_session("streamlake-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
