import boto3
import os

def authenticate_s3():
    # Cargar credenciales desde variables de entorno (puedes usar otros métodos de autenticación)
    s3 = boto3.client('s3')
    return s3

def upload_to_s3(bucket_name, source_file_name, destination_blob_name):
    s3 = authenticate_s3()
    
    # Subir el archivo al bucket
    s3.upload_file(source_file_name, bucket_name, destination_blob_name)
    print(f"File {source_file_name} uploaded to {destination_blob_name} in bucket {bucket_name}.")


