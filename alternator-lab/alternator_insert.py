from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

ddb = boto3.resource("dynamodb", endpoint_url="http://localhost:8000",
                     region_name="us-east-1",
                     aws_access_key_id="dummy", aws_secret_access_key="dummy")
retail = ddb.Table("retail")