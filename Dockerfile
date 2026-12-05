FROM python:3.11-slim
WORKDIR /airbyte/integration_code
COPY source_sftp_dbf/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY source_sftp_dbf/ ./source_sftp_dbf/
COPY source_sftp_dbf/main.py ./main.py
COPY source_sftp_dbf/spec.json ./spec.json
ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/main.py"]
