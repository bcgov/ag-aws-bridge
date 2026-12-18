import json
from pathlib import Path
from typing import Any, Dict
import zipfile
import boto3
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
#import requests
import urllib3
import urllib.parse
import os 
import time
import uuid
import smbclient

from lambda_structured_logger import LambdaStructuredLogger, LogLevel, LogStatus
from datetime import datetime, timezone
from bridge_tracking_db_layer import DatabaseManager, StatusCodes, get_db_manager
from sts_credential_manager import STSCredentialManager
from datetime import timedelta
from botocore.config import Config


class Constants:
    IN_PROGRESS = "IN_PROGRESS"
    ERROR = "ERROR",
    PROCESS_NAME = "TransferService"
    REGION_NAME = "ca-central-1"
    EDT_S3_PICKUP_ROOT = "edt_s3_share"
    EDT_S3_PICKUP_FOLDER = "edt_s3_folder"
    EDT_S3_PICKUP_ARCHIVE = "edt_s3_archive"
    BRIDGE_S3_PROCESSING_FOLDER = "bridge_s3_processing"
    HTTP_OK_CODE = 200
    HTTP_ERROR_CODE = 400
    IMPORT_REQUESTED= "IMPORT-REQUESTED"
    FIRST_ATTEMPT_COUNT = 1
    CASE_SHARE_RECEIVED_SQS = "q-axon-case-share-received.fifo"
    TRANSFER_COMPLETED_SQS = "q-axon-transfer-completion.fifo"
    TRANSFER_EXCEPTION_SQS = "q-transfer-exception.fifo"
    NOTIFY_SOURCE_AGENCY = "notify_source_on_complete"
    NOTIFY_BCPS = "notify_bcps_on_complete"
    NOTIFY_SYS_ADMIN = "notify_sysadmin_on_complete"
    VALID_CASE_JOB_STATUS_CODE = "20"
    COMPLETED_STATUS = "100"
    TRANSFER_STATE_NOTIFIER_LAMBDA_NAME = "transfer-state-notifier"
    TRANSFER_EXCEPTION_INITIAL_EXCEP_SQS = "q-transfer-exception-early-notify.fifo"
    INACTIVE_CASE_STATUS = "21"
    INVALID_AGENCY_IDENTIFIER = "22"
    FAILED = "110"
    IMPORT_FAILED = "83"
    IMPORTED_WITH_ERRORS = "84"
    IMPORTED = "82"
    REJECTED_CATEGORY = "rejected"
    FAILED_CATEGORY = "failed"
    TRANSFER_ISSUES = "transferredIssues"


class TransferService:
    """Main class to process EDT Transfer SQS message"""
    def __init__(self, env_stage: str, logger: LambdaStructuredLogger, job_id: str):
            """Initialize the validator with environment stage, logger, and job ID."""
            self.env_stage = env_stage
            self.logger = logger
            self.job_id = job_id
            
            self.ssm_client, self.sqs_client,  self.eventbridge,self.email_client = self._initialize_aws_clients()
            self.http = self._initialize_http_pool()
            self.parameters = self._get_ssm_parameters()

    def _initialize_aws_clients(self) -> tuple:
        """Initialize AWS clients and resources with custom configuration."""
        config = Config(connect_timeout=5, retries={"max_attempts": 5, "mode": "standard"})
        return (
            boto3.client("ssm", region_name=Constants.REGION_NAME, config=config),
            boto3.client('sqs', region_name=Constants.REGION_NAME, config=config),
            boto3.client('events',region_name=Constants.REGION_NAME),
            boto3.client('ses', region_name=Constants.REGION_NAME)
        )
    

    def _initialize_http_pool(self) -> urllib3.PoolManager:
        """Initialize HTTP connection pool with retries and timeout."""
        return urllib3.PoolManager(
            timeout=urllib3.Timeout(connect=5.0, read=10.0),
            retries=urllib3.Retry(total=3, backoff_factor=1)
        )

    def _get_ssm_parameters(self) -> dict:
        """Retrieve and process SSM parameters."""
        parameter_names = [
            f'/{self.env_stage}/edt/api/bearer',
            f'/{self.env_stage}/edt/api/import_url',
            f'/{self.env_stage}/edt/api/import_template',
            f'/{self.env_stage}/axon/api/client_id',
            f'/{self.env_stage}/bridge/transfer/email_on_failure_flag',
            f'/{self.env_stage}/bridge/transfer/email_on_success_flag',
            f'/{self.env_stage}/bridge/transfer/email_on_failure_address',
            f'/{self.env_stage}/bridge/transfer/email_on_success_address',
            f'/{self.env_stage}/bridge/transfer/smb_hostname',
            f'/{self.env_stage}/bridge/transfer/smb_domain',
            f'/{self.env_stage}/bridge/transfer/smb_port'
            ]
        
        try:
           
            parameters = {}
            batch_size = 10
            for i in range(0, len(parameter_names), batch_size):
                batch = parameter_names[i:i + batch_size]
                ssm_response = self.ssm_client.get_parameters(Names=batch, WithDecryption=True)
    
                if 'InvalidParameters' in ssm_response and len(ssm_response['InvalidParameters']) > 0:
                    raise ValueError(f"Invalid parameters: {ssm_response['InvalidParameters']}")
    
                for param in ssm_response['Parameters']:
                    parameters[param['Name']] = param['Value']

            if ssm_response.get('InvalidParameters'):
                self.logger.log_error(
                    event="SSM Param Retrieval",
                    error=f"Failed to retrieve parameters: {ssm_response['InvalidParameters']}",
                    job_id=self.job_id
                )
                raise ValueError(f"Failed to retrieve some parameters: {ssm_response['InvalidParameters']}")
            
            
            self.logger.log_success(
                event="SSM Param Retrieval",
                message="Parameters collected successfully",
                job_id=self.job_id,
                custom_metadata={"parameter_names": parameter_names}
            )
            return parameters
        except Exception as e:
            self.logger.log_error(event="SSM Param Retrieval Failed", error=str(e), job_id=self.job_id)
            raise
   
    def connect_smb(self, ssm_parameters:Dict[str,Any])->smbclient:
        try:
            # Connect to the SMB share
            self.logger.log_info(
                event="Connecting to SMB share",
                message="Connecting to SMB share",
                job_id=self.job_id
            )
            smb_connection = smbclient.Connection(
                hostname=ssm_parameters[f'/{self.env_stage}/bridge/transfer/smb_hostname'],
                username=ssm_parameters[f'/{self.env_stage}/bridge/transfer/smb_username'],
                password=ssm_parameters[f'/{self.env_stage}/bridge/transfer/smb_password'],
                domain=ssm_parameters[f'/{self.env_stage}/bridge/transfer/smb_domain'],
                port=ssm_parameters[f'/{self.env_stage}/bridge/transfer/smb_port']

            )
            return smb_connection
        except Exception as e:
            self.logger.log_error(event="SMB Connection Failed", error=str(e), job_id=self.job_id)

    def dedup_file_name(self, file_names:Dict[str,Any], input_file_name:str)->str:
        # Deduplicate file name
        file_upload_date = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        path = Path(input_file_name)
        input_file_name = path.stem + "_" + file_upload_date + path.suffix
        counter = 1

        # Check if the file name already exists in the dic
        for name in file_names:
            if name == input_file_name:
                path = Path(input_file_name)
                input_file_name =f'{path.stem}_{file_upload_date}_{counter}{path.suffix}'
                counter += 1
            else:
                break
        return input_file_name
    def get_access_token(self, tenant_id, client_id, client_secret):
        """ Authenticate with Azure AD and get OAuth token for Microsoft Graph API
    
        Args:
        tenant_id: Azure AD Tenant ID
        client_id: Azure AD Application (Client) ID
        client_secret: Azure AD Client Secret (decrypted from SecureString)
        """
        url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    
        data = {
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': client_secret,  # Using decrypted secret from SSM
        'scope': 'https://graph.microsoft.com/.default'
        }
    
        response = self.http.post(url, data=data, timeout=10)
        response.raise_for_status()
    
        return response.json()['access_token']   
    
    def sendEmail(self, job_id:str, destination_emails:list[str], source_email:str, triggerQueue:str, subject_line:str, body_text:str, access_token:str, destination_email:str)->bool:
        """
        Send email via Microsoft Graph API
        Args:
            token: OAuth access token
            from_address: Sender email address (must be authorized)
            to_addresses: List of recipient email addresses
            subject: Email subject line
            body: Email body content (plain text)
        """
       # Create the email message
        url = f"https://graph.microsoft.com/v1.0/users/{source_email}/sendMail"
        html_body_text = ""
        headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'
        }
        try:
            self.logger.log_start("start send email", job_id=job_id) 
             # Build recipient list
            to_recipients = [
                {'emailAddress': {'address': email}} 
                for email in destination_emails
            ]

            email_message = {
                'message': {
                    'subject': subject_line,
                    'body': {
                        'contentType': 'Text',
                        'content': body_text
                    },
                    'toRecipients': [],       # Required by Graph API - must be present but can be empty
                    'bccRecipients': to_recipients,
                    'internetMessageHeaders': [   
                        {
                            'name': 'x-ms-exchange-organization-encryptmessage',
                            'value': 'true'
                        }
                    ]
                }
            }
            
            response = self.http.request(method="POST",
                url = url,
                headers=headers,
                body=json.dumps(email_message).encode("utf-8")   
            )

            if response:
                    try:
                        if response['ResponseMetadata']['HTTPStatusCode'] == 200:
                            self.logger.log_success(event="Sending email succeeded.", job_id=job_id)
                            return True
                    except Exception as emailError:
                            self.logger.log_error(
                            event="Sending email failed.",
                            error=emailError,
                            job_id=job_id
                            )
                    return False  # Abort processing early
          
           
        except Exception as e:
            self.logger.log_error(
                event="Sending email failed.",
                
                error=e,
                job_id=job_id,
               
                )
            return False # Abort processing early
    
def lambda_handler(event, context):
    #os.environ["OTEL_PYTHON_DISABLED"] = "true"

    # Initialize the logger
    logger = LambdaStructuredLogger()

    # Extract request information
    request_id = context.aws_request_id

    # Log the start of the function
    logger.log_start(
        event="Evidence Transfer Service Start",
        job_id=context.aws_request_id
    )

    # Get environment stage from environment variable
    env_stage = os.environ.get("ENV_STAGE", "dev-test")

     # Base context data for all log entries
    base_context = {
        "request_id": request_id,
        "function_name": context.function_name,
        "env_stage": env_stage,
    }

    # Initialize AWS SSM client
    config = Config(connect_timeout=5, retries={"max_attempts": 5, "mode": "standard"})
    ssm_client = boto3.client("ssm", region_name=f'{Constants.AWS_REGION}', config=config)
    #logger.log(event="checkpoint", status=LogStatus.IN_PROGRESS, message="After [ssm init]")
    sqs = boto3.client('sqs')
   
    
    bridge_file_name = ""
    destination_email = ssm_params[f'/{transferService.env_stage}/bridge/transfer/destination_email']
    source_email = ssm_params[f'/{transferService.env_stage}/bridge/transfer/source_email']
    tenant_id = ssm_params[f'/{transferService.env_stage}/bridge/notifications/azure_email_tenant']
    client_id = ssm_params[f'/{transferService.env_stage}/bridge/notifications/azure_email_client']
    client_secret = ssm_params[ f'/{transferService.env_stage}/bridge/notifications/azure_email_secret']
    access_token = transferService.get_access_token(tenant_id=tenant_id, client_id=client_id, client_secret=client_secret)
    if not event.get("Records"):
        logger.log(event="SQS Poll", status=Constants.IN_PROGRESS, 
        message="No messages in queue", job_id=context.aws_request_id)
        return {'statusCode': Constants.HTTP_OK_CODE, 'body': 'No messages to process'}
        
    for record in event["Records"]:
        attrs = record.get('messageAttributes', {})
        queue_arn = record['eventSourceARN']
        if 'file_name' in attrs:
            attr = attrs['file_name']
            bridge_file_name = attr['stringValue'] if attr['dataType'] == 'String' else attr.get('binaryValue')
    
        # copy from bridge s3 to ag unc with smb, archive
        try:
            transferService = TransferService(logger, request_id, ssm_client, env_stage)
            ssm_params = transferService._get_ssm_parameters()
            sent_email_flag = False

            # Log the start of the function
            logger.log_start(event=Constants.PROCESS_NAME, job_id=request_id)
            smb_folder_path = f'{ssm_params['']//{ssm_params['']}}'
            
            smb_connection  = transferService._get_smb_connection(ssm_params)

            target_file_names = smb_connection.listdir(smb_folder_path)
            bridge_file_name = transferService.dedup_file_name(target_file_names, bridge_file_name)
            send_email_flag_failure = ssm_params[f'/{transferService.env_stage}/bridge/transfer/email_on_failure_flag']
            send_email_flag_success = ssm_params[f'/{transferService.env_stage}/bridge/transfer/email_on_success_flag']
            destination_email = ""
            source_email = ""
            if bridge_file_name and target_file_names:
                with smb_connection.open_file(smb_folder_path, mode="rb") as dst, \
                open(bridge_file_name, "wb") as src:
                    dst.write(src.read())
            else:
                 with smb_connection.open_file(smb_folder_path, mode="rb") as dst, \
                                open(bridge_file_name, "wb") as src:
                                    dst.write(src.read())

            logger.log(event="Send file to AG share", status=Constants.IN_PROGRESS, 
                    message="File sent successfully", job_id=context.aws_request_id)
           
            body_text = ""
            if send_email_flag_success and send_email_flag_success == "Y" :
                 body_text = body_text + "File transfer successful"
                 sent_email_flag = transferService.sendEmail(request_id,destination_email, source_email, "","Bridge File Transfer successful",body_text,access_token,destination_email)
                
            elif send_email_flag_failure and send_email_flag_failure == "Y":
                body_text = body_text + "File transfer failed"
                sent_email_flag = transferService.sendEmail(request_id,destination_email, source_email, "","Bridge File Transfer unsuccessful",body_text,access_token,destination_email)

            if sent_email_flag and sent_email_flag == True:
                          logger.log(event="Sending email", status=Constants.IN_PROGRESS, 
                                             message="File sent successfully", job_id=context.aws_request_id)
            
            result = {"statusCode": Constants.HTTP_OK_CODE, "body": "Success transferring file from Bridge to AG UNC.Email sent"}
            transferService.logger.log_success(
                event="Transfer Service End",
                message="Successfully completed execution",
                job_id=context.aws_request_id
            )

            return result
        except Exception as e:
            print(f"Error sending file: {e}")
            if send_email_flag_failure and send_email_flag_failure == "Y" :
                sent_email_flag = transferService.sendEmail(request_id,destination_email, source_email, "","Bridge Transfer Unsuccessful",body_text,access_token,destination_email)

            if sent_email_flag and sent_email_flag == True:
                  logger.log(event="Sending email", status=Constants.ERROR, 
                                 message="File not sent successfully", job_id=context.aws_request_id)
            result = {"statusCode": 200, "body": "Exception in transferring Bridge file to AG UNC, email sent."}
            error_message_inner = str(e)
            logger.log(
            event=event,
            level=LogLevel.ERROR,
            status=LogStatus.FAILURE,
            message="bridge_data_transferor_failure_exception",
            context_data={
                "env_stage": env_stage,
                "job_id": request_id,
                "error": error_message_inner,
                },
            )
        
            return {
            'success': False,
            'error': error_message_inner
            }
            
    