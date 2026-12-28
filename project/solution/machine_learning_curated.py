import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1798478487710 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AccelerometerTrusted_node1798478487710")

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1798478489258 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="StepTrainerTrusted_node1798478489258")

# Script generated for node SQL Query
SqlQuery897 = '''
SELECT sensorreadingtime, serialnumber, distancefromobject, email, act.x, act.y, act.z FROM step_trainer_trusted st
JOIN accelerometer_trusted act on st.sensorreadingtime = act.timestamp;
'''
SQLQuery_node1798493225387 = sparkSqlQuery(glueContext, query = SqlQuery897, mapping = {"accelerometer_trusted":AccelerometerTrusted_node1798478487710, "step_trainer_trusted":StepTrainerTrusted_node1798478489258}, transformation_ctx = "SQLQuery_node1798493225387")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1798493225387, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798477622013", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1798478668198 = glueContext.getSink(path="s3://logan-ruf-wgu/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1798478668198")
AmazonS3_node1798478668198.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1798478668198.setFormat("json")
AmazonS3_node1798478668198.writeFrame(SQLQuery_node1798493225387)
job.commit()