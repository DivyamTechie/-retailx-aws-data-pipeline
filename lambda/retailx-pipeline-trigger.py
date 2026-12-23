import boto3
import json

def lambda_handler(event, context):
    print("New file uploaded to S3:", json.dumps(event))
    
    sfn = boto3.client('stepfunctions', region_name='ap-southeast-2')
    
    # Start Step Functions - It will run Cleaning then Gold
    response = sfn.start_execution(
        stateMachineArn='arn:aws:states:ap-southeast-2:819290482170:stateMachine:retailx-pipeline-orchestrator'
    )
    
    print("Step Functions Started:", response['executionArn'])
    
    return {
        'statusCode': 200,
        'body': json.dumps('Step Functions Triggered Successfully')
    }
