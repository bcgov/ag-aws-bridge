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

from lambda_structured_logger import LambdaStructuredLogger, LogLevel, LogStatus
from datetime import datetime, timezone
from bridge_tracking_db_layer import DatabaseManager, StatusCodes, get_db_manager
from sts_credential_manager import STSCredentialManager
from datetime import timedelta
from botocore.config import Config


class Constants:
    IN_PROGRESS = "IN_PROGRESS"
    ERROR = "ERROR",
    PROCESS_NAME = "edtBIDataCollector"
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

class EdtBIDataCollector:
    """Main class to call EDT to the data file and transfer"""
    def __init__(self, env_stage: str, logger: LambdaStructuredLogger, job_id: str):
            """Initialize the validator with environment stage, logger, and job ID."""
            self.env_stage = env_stage
            self.logger = logger
            self.job_id = job_id
            self.ssm_client, self.sqs_client,  self.eventbridge = self._initialize_aws_clients()
            self.http = self._initialize_http_pool()
            self.parameters = self._get_ssm_parameters()

    def _initialize_aws_clients(self) -> tuple:
        """Initialize AWS clients and resources with custom configuration."""
        config = Config(connect_timeout=5, retries={"max_attempts": 5, "mode": "standard"})
        return (
            boto3.client("ssm", region_name=Constants.REGION_NAME, config=config),
            boto3.client('sqs', region_name=Constants.REGION_NAME, config=config),
            #boto3.resource("dynamodb", region_name=Constants.REGION_NAME).Table(Constants.AGENCY_LOOKUP_TABLE_NAME),
            #boto3.resource("dynamodb", region_name=Constants.REGION_NAME).Table(Constants.NOTIFICATION_MATRIX_TABLE),
            boto3.client('events',region_name=Constants.REGION_NAME)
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
            
            ]
        
        try:
            #ssm_response = self.ssm_client.get_parameters(Names=parameter_names, WithDecryption=True)
           #parameters = {param['Name']: param['Value'] for param in ssm_response['Parameters']}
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
   
    def transfer_data_from_edt(
        self,
        source_bucket: str,
        source_key: str,
        dest_bucket: str,
        dest_key: str,
        temp_credentials: Dict[str, Any],
        logger,
        event: Dict[str, Any],
        env_stage: str,
        job_id: str,
    ) -> Dict[str, Any]:
        """
        Transfer evidence package from EDT S3 to BRIDGE S3.
        Validates a CSV exists in the zip, extracts its path, and transfers the file.
        Uses a download/upload approach because EDT credentials don't have access
        to the BRIDGE S3 bucket.

        Returns:
            Dict with success status, file info, load_file_path (csv path), and
            transfer details.
        """

        local_path = None
        log_prefix = "edt_bi_data_collector"

        def _log(level, status, message, **context):
            logger.log(
                event=event,
                level=level,
                status=status,
                message=f"{log_prefix}_{message}",
                context_data={"env_stage": env_stage, "job_id": job_id, **context},
            )

        try:
            # Source (EDT bucket) -> Lambda's execution role
            source_s3_client = boto3.client(
                "s3",
                aws_access_key_id=temp_credentials["AccessKeyId"],
                aws_secret_access_key=temp_credentials["SecretAccessKey"],
                aws_session_token=temp_credentials["SessionToken"],
                region_name=Constants.REGION_NAME,
            )
            # Destination (Bridge bucket) 
            dest_s3_client = boto3.client("s3", region_name=Constants.REGION_NAME)

            # Get source object metadata
            _log(
                LogLevel.INFO,
                LogStatus.IN_PROGRESS,
                "getting_file_metadata",
                source_bucket=source_bucket,
                source_key=source_key,
            )

            head_response = source_s3_client.head_object(
                Bucket=source_bucket, Key=source_key
            )
            file_size = head_response["ContentLength"]
            file_size_gb = file_size / (1024 ** 3)

            _log(
                LogLevel.INFO,
                LogStatus.SUCCESS,
                "file_size_determined",
                file_size_bytes=file_size,
                file_size_gb=round(file_size_gb, 2),
            )

            # Efficient multipart settings
            config = TransferConfig(
                multipart_threshold=100 * 1024 * 1024,  # use multipart for files > 100MB
                max_concurrency=10,
                multipart_chunksize=100 * 1024 * 1024,  # 100MB chunks
                use_threads=True,
            )

            # Download from EDT bucket
            local_path = f"/tmp/{job_id}_{Path(source_key).name}"

            _log(
                LogLevel.INFO,
                LogStatus.IN_PROGRESS,
                "downloading_from_source",
                local_path=local_path,
                file_size_gb=round(file_size_gb, 2),
            )

            source_s3_client.download_file(
                source_bucket, source_key, local_path, Config=config
            )

           
            _log(LogLevel.INFO, LogStatus.SUCCESS, "download_complete")

            # Extract and validate CSV path from zip
            _log(LogLevel.INFO, LogStatus.IN_PROGRESS, "extracting_csv_path")

            with zipfile.ZipFile(local_path, "r") as zip_ref:
                file_list = zip_ref.namelist()

                _log(
                    LogLevel.INFO,
                    LogStatus.SUCCESS,
                    "zip_contents_listed",
                    file_count=len(file_list),
                )

                csv_files = [f for f in file_list if f.lower().endswith(".csv")]

            if not csv_files:
                # Logged once by the generic handler below
                raise ValueError(f"No CSV file found in zip archive. Files: {file_list}")

            csv_path = csv_files[0]  # use the first CSV found

            _log(
                LogLevel.INFO,
                LogStatus.SUCCESS,
                "csv_path_extracted",
                csv_path=csv_path,
                csv_count=len(csv_files),
            )

            # Upload to Bridge bucket
            _log(
                LogLevel.INFO,
                LogStatus.IN_PROGRESS,
                "uploading_to_dest",
                dest_bucket=dest_bucket,
                dest_key=dest_key,
            )

            dest_s3_client.upload_file(
                local_path, dest_bucket, dest_key, Config=config
            )

            _log(LogLevel.INFO, LogStatus.SUCCESS, "upload_complete")

            # Verify the file exists in destination and sizes match
            dest_head = dest_s3_client.head_object(Bucket=dest_bucket, Key=dest_key)
            dest_size = dest_head["ContentLength"]
            sizes_match = dest_size == file_size

            _log(
                LogLevel.INFO if sizes_match else LogLevel.ERROR,
                LogStatus.SUCCESS if sizes_match else LogStatus.FAILURE,
                "transfer_verified",
                dest_file_size=dest_size,
                source_file_size=file_size,
                sizes_match=sizes_match,
            )

            if not sizes_match:
                raise ValueError(
                    f"Size mismatch after transfer: source={file_size}, dest={dest_size}"
                )
            else:
                 #need to archive file just copied
                 edt_archive_path = f'{source_bucket}/{self.parameters['edt_s3_archive']}'
                 source_s3_client.copy_object(
                                    Bucket=edt_archive_path,
                                    Key=dest_key,
                                    CopySource={'Bucket': source_bucket, 'Key': source_key}
                            )
                 source_s3_client.delete_object(
                                Bucket=source_bucket,
                                Key=source_key
                            )
                 _log(LogLevel.INFO, LogStatus.SUCCESS, "archived EDT source file")
            return {
                "success": True,
                "file_size": file_size,
                "file_size_gb": round(file_size_gb, 2),
                "method": "download_upload",
                "source": f"s3://{source_bucket}/{source_key}",
                "destination": f"s3://{dest_bucket}/{dest_key}",
                "load_file_path": csv_path,
            }

        except zipfile.BadZipFile as e:
            error_message = f"Invalid or corrupted zip file: {str(e)}"
            _log(LogLevel.ERROR, LogStatus.FAILURE, "bad_zip_file", error=error_message)
            return {"success": False, "error": error_message}

        except Exception as e:
            error_message = str(e)
            _log(
                LogLevel.ERROR,
                LogStatus.FAILURE,
                "transfer_failed",
                error=error_message,
            )
            return {"success": False, "error": error_message}

        finally:
            # Always clean up the temp file (success or failure)
            if local_path and os.path.exists(local_path):
                try:
                    os.remove(local_path)
                    _log(LogLevel.INFO, LogStatus.SUCCESS, "tmp_file_cleaned")
                except Exception as cleanup_error:
                    _log(
                        LogLevel.WARNING,
                        LogStatus.FAILURE,
                        "final_cleanup_warning",
                        error=str(cleanup_error),
                    )
    def create_sqs_message(self, job_id: str, queue_url:str,  body_json:str, messageGroupId:str, messageDeDupId:str) -> Dict:
        """Create a properly formatted SQS message for evidence download."""
        try:

           response =  self.sqs.send_message(
                QueueUrl=queue_url,
                MessageBody=json.dumps(body_json),
                MessageGroupId=messageGroupId,
                MessageDeduplicationId=messageDeDupId
            
            )
           self.logger.log_success(event=Constants.PROCESS_NAME, message=f"Successfully created SQS message for job {job_id}")
           return {
                 "sqs_message_id" : response['MessageId']
                }
        except Exception as e:
             
            self.logger.log_error(event=Constants.PROCESS_NAME, error=e)
            return False
def lambda_handler(event, context):
    #os.environ["OTEL_PYTHON_DISABLED"] = "true"

    # Initialize the logger
    logger = LambdaStructuredLogger()

    # Extract request information
    request_id = context.aws_request_id

    # Log the start of the function
    logger.log_start(
        event="EDT BI Data Collector Start",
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
    ssm_client = boto3.client("ssm", region_name="ca-central-1", config=config)
    #logger.log(event="checkpoint", status=LogStatus.IN_PROGRESS, message="After [ssm init]")
    sqs = boto3.client('sqs')
   
    env_stage = os.environ.get('ENV_STAGE', 'dev-test')
    try:
            edtBIDataCollector = EdtBIDataCollector(logger, request_id, ssm_client, env_stage)
            ssm_params = edtBIDataCollector._get_ssm_parameters()
            # Log the start of the function
            logger.log_start(event=Constants.PROCESS_NAME, job_id=request_id)

            # Assume EDT's role
            logger.log(
            event=event,
            level=LogLevel.INFO,
            status=LogStatus.IN_PROGRESS,
            message="EdtBIDataCollector_assuming_edt_role",
            context_data={
                "env_stage": env_stage,
                "job_id": request_id,
            },)
        
            # Initialize STS Credential Manager (uses Lambda's current role credentials)
            cred_manager = STSCredentialManager(region_name=Constants.REGION_NAME)
        
            # Assume EDT's role using job_id - duration of 1800 seconds (30 minutes)
            temp_credentials = cred_manager.assume_role_with_job_id(
                job_id=request_id,
                duration=1800
            )
        
            if not temp_credentials:
                error_msg = f"Failed to assume EDT DEMS role for job_id: {request_id}"
                logger.log(
                event=event,
                level=LogLevel.ERROR,
                status=LogStatus.FAILURE,
                message="EdtBIDataCollector_assuming_edt_role_failed",
                context_data={
                    "env_stage": env_stage,
                    "job_id": request_id,
                    "error": error_msg,
                },
                )
                raise RuntimeError(error_msg)
        
            logger.log(
            event=event,
            level=LogLevel.INFO,
            status=LogStatus.SUCCESS,
            message="edt_bi_data_transferor_role_assumed",
            context_data={
                "env_stage": env_stage,
                "job_id": request_id,
                "assumed_role_arn": temp_credentials['AssumedRoleArn'],
                "credentials_expire": temp_credentials['Expiration'].isoformat(),
            },
            )
        
            # Get source and destination S3 information
            source_bucket = ssm_params[Constants.EDT_S3_PICKUP_ROOT]
            source_key = ""
            dest_bucket = ""
            dest_key = f"{edt_bucket_subfolder}/{source_key}"

            edt_bucket_subfolder = ssm_params.get(Constants.EDT_S3_PICKUP_FOLDER, '').strip('/')
            edt_files = edtBIDataCollector.transfer_data_from_edt(source_bucket,source_key,dest_bucket,dest_key,temp_credentials,logger,env_stage,request_id)
            if edt_files:
                # Log success and return the response
                logger.log_success(
                event="call to edt",
                message="Call to get files successful",
                job_id = context.aws_request_id,
                custom_metadata={"status_code": Constants.HTTP_STATUS_CODE_SUCCESS, "edt_bucket": source_bucket}
                )

                logger.log(
                            event=event,
                            level=LogLevel.INFO,
                            status=LogStatus.SUCCESS,
                            message="archiving EDT Files",
                            context_data={
                                "env_stage": env_stage,
                                "job_id": request_id,
                                "file_count": len(edt_files),
                            },
                            )
                archive_s3_client = boto3.client("s3", region_name=Constants.REGION_NAME)
                archive_bucket = ""
                archive_key = ""
                archive_s3_client.upload_file(
                dest_bucket,
                archive_bucket,
                archive_key,
                Config=config
                )
                body_json = ""
                queue_url = ""

                sqs_result = edtBIDataCollector.create_sqs_message(request_id,queue_url, body_json,f'edt_bi_data_collector_{request_id}',f'edt_bi_data_collector')
                if sqs_result:
                    logger.log(
                    event=event,
                    level=LogLevel.INFO,
                    status=LogStatus.SUCCESS,
                    message="Created SQS message to process EDT files",
                    request_id=request_id )
            else:
                logger.log(
                    event=event,
                    level=LogLevel.INFO,
                    status=LogStatus.SUCCESS,
                    message="No files found in EDT bucket",
                    request_id=request_id )



    except Exception as e:
        print(f"Error sending message: {e}")
                    
        result = {"statusCode": 200, "body": "Success calling API, at least 1 result found."}
        return result
       
            
    

    except Exception as e:
        logger.log_error(
            event="SSM Param Retrieval",
            error=e,
            job_id=context.aws_request_id
        )
        return {
            'statusCode': 500,
            'body': json.dumps({
                'message': 'Error retrieving parameters',
                'error': str(e)
            })
        }
    