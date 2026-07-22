import os
import boto3
from botocore.exceptions import ClientError

rds_client = boto3.client("rds")

DB_INSTANCE_ID = os.environ["RDS_INSTANCE_IDENTIFIER"]  # e.g. myapp-dev-rds
ENVIRONMENT = os.environ.get("ENVIRONMENT", "dev")

def lambda_handler(event, context):
    """
    Event should include: {"action": "start"} or {"action": "stop"}
    """
    action = event.get("action")
    if action not in ("start", "stop"):
        response = {
            "statusCode": 400,
            "body": f"Invalid or missing action: {action}"
        }
        print(response)
        return response

    try:
        # Get current status
        describe_resp = rds_client.describe_db_instances(
            DBInstanceIdentifier=DB_INSTANCE_ID
        )
        db_instance = describe_resp["DBInstances"][0]
        current_status = db_instance["DBInstanceStatus"]  # e.g. "stopped", "available", "stopping", "starting"
    except ClientError as e:
        response = {
            "statusCode": 500,
            "body": f"Error describing DB instance {DB_INSTANCE_ID}: {str(e)}"
        }
        print(response)
        return response

    # Idempotent handling based on current status
    if action == "start":
        if current_status in ("available", "starting"):
            response =  {
                "statusCode": 200,
                "body": (
                    f"RDS instance {DB_INSTANCE_ID} in env {ENVIRONMENT} "
                    f"is already {current_status}, no start called."
                )
            }
            print(response)
            return response

        try:
            resp = rds_client.start_db_instance(
                DBInstanceIdentifier=DB_INSTANCE_ID
            )
            new_status = resp["DBInstance"]["DBInstanceStatus"]
            response = {
                "statusCode": 200,
                "body": (
                    f"Start requested for RDS instance {DB_INSTANCE_ID} in env {ENVIRONMENT}, "
                    f"previous status: {current_status}, new status: {new_status}"
                )
            }
            return response

        except ClientError as e:
            response =  {
                "statusCode": 500,
                "body": f"Error starting DB instance {DB_INSTANCE_ID}: {str(e)}"
            }
            print(response)
            return response

    if action == "stop":
        if current_status in ("stopped", "stopping"):
            response = {
                "statusCode": 200,
                "body": (
                    f"RDS instance {DB_INSTANCE_ID} in env {ENVIRONMENT} "
                    f"is already {current_status}, no stop called."
                )
            }
            print(response)
            return response

        try:
            resp = rds_client.stop_db_instance(
                DBInstanceIdentifier=DB_INSTANCE_ID
            )
            new_status = resp["DBInstance"]["DBInstanceStatus"]
            response = {
                "statusCode": 200,
                "body": (
                    f"Stop requested for RDS instance {DB_INSTANCE_ID} in env {ENVIRONMENT}, "
                    f"previous status: {current_status}, new status: {new_status}"
                )
            }
            print(response)
            return response
        except ClientError as e:
            response = {
                "statusCode": 500,
                "body": f"Error stopping DB instance {DB_INSTANCE_ID}: {str(e)}"
            }
            print(response)
            return response
