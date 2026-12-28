import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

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

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1798222994177 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_landing", transformation_ctx="AccelerometerLanding_node1798222994177")

# Script generated for node Customer Trusted
CustomerTrusted_node1798222997449 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1798222997449")

# Script generated for node Join
Join_node1798223370303 = Join.apply(frame1=AccelerometerLanding_node1798222994177, frame2=CustomerTrusted_node1798222997449, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1798223370303")

# Script generated for node Select Fields
SelectFields_node1798223719850 = SelectFields.apply(frame=Join_node1798223370303, paths=["user", "timestamp", "x", "y", "z"], transformation_ctx="SelectFields_node1798223719850")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SelectFields_node1798223719850, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798222903827", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1798223750571 = glueContext.getSink(path="s3://logan-ruf-wgu/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1798223750571")
AmazonS3_node1798223750571.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AmazonS3_node1798223750571.setFormat("glueparquet", compression="uncompressed")
AmazonS3_node1798223750571.writeFrame(SelectFields_node1798223719850)
job.commit()