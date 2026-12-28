import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
import re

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

# Script generated for node Amazon S3 - Customer Landing
AmazonS3CustomerLanding_node1797989350977 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://logan-ruf-wgu/customer/landing/"], "recurse": True}, transformation_ctx="AmazonS3CustomerLanding_node1797989350977")

# Script generated for node Privacy Filter
PrivacyFilter_node1797989495520 = Filter.apply(frame=AmazonS3CustomerLanding_node1797989350977, f=lambda row: (not(row["shareWithResearchAsOfDate"] == 0)), transformation_ctx="PrivacyFilter_node1797989495520")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=PrivacyFilter_node1797989495520, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797988887749", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1797989551718 = glueContext.write_dynamic_frame.from_options(frame=PrivacyFilter_node1797989495520, connection_type="s3", format="json", connection_options={"path": "s3://logan-ruf-wgu/customer/trusted/", "partitionKeys": []}, transformation_ctx="AmazonS3_node1797989551718")

job.commit()