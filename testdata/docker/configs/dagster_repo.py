from dagster import Definitions, job, op


@op
def extract():
    return 1


@job
def etl_daily():
    extract()


defs = Definitions(jobs=[etl_daily])
