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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1798404393253 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_landing", transformation_ctx="StepTrainerLanding_node1798404393253")

# Script generated for node Customer Trusted
CustomerTrusted_node1798404390192 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1798404390192")

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1798404392725 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AccelerometerTrusted_node1798404392725")

# Script generated for node Join and Filter
SqlQuery802 = '''
SELECT DISTINCT ct.email, ct.serialNumber, ct.sharewithresearchasofdate FROM customer_trusted ct
JOIN accelerometer_trusted act ON act.user = ct.email
JOIN step_trainer_landing stl ON stl.sensorreadingtime = act.timestamp
WHERE ct.sharewithresearchasofdate < act.timestamp;
'''
JoinandFilter_node1798405865383 = sparkSqlQuery(glueContext, query = SqlQuery802, mapping = {"accelerometer_trusted":AccelerometerTrusted_node1798404392725, "customer_trusted":CustomerTrusted_node1798404390192, "step_trainer_landing":StepTrainerLanding_node1798404393253}, transformation_ctx = "JoinandFilter_node1798405865383")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=JoinandFilter_node1798405865383, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798404372807", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1798405003223 = glueContext.getSink(path="s3://logan-ruf-wgu/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1798405003223")
AmazonS3_node1798405003223.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_curated")
AmazonS3_node1798405003223.setFormat("json")
AmazonS3_node1798405003223.writeFrame(JoinandFilter_node1798405865383)
job.commit()