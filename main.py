import sys
from airbyte_cdk.entrypoint import launch
from source_sftp_dbf.source import SourceSftpDbf

if __name__ == "__main__":
    launch(SourceSftpDbf(), sys.argv[1:])
