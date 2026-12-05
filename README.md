# Airbyte SFTP DBF source

Python Airbyte source that scans a configured SFTP directory for matching DBF files, either directly or inside ZIP archives. The `encoding` connection setting selects the character encoding used to read DBF field names and text values. It defaults to `cp866` for Russian DOS data.

## Configuration

See [`example-config.json`](example-config.json). Choose `encoding` from the connection form: `cp437`, `cp850`, `cp852`, `cp866`, `cp874`, or Windows code pages `cp1250`–`cp1257`. The selected encoding is used both when discovering DBF columns and when reading records. Set `zip_archive` to `true` (default) to scan ZIP contents, or `false` to scan DBF files directly in `remote_directory`. Each `rules` entry creates an Airbyte stream named by `stream_name`. `dbf_pattern` is a Python regular expression applied to the DBF basename, including nonstandard extensions such as `.016`. `filename_regex` applies to ZIP basenames and is ignored in direct-file mode.

`dbf_filename_regex` accepts a JSON object mapping output field names to regexes. A regex with one capture group returns that group; with no capture groups it returns the full match. For example, `"ORG_CODE": "^S(\\w{2})2290\\.\\d{3}$"` extracts `R4` from `SR42290.016`. To combine parts of a filename, use a `pattern` and a `format`, such as `"FILE": {"pattern": "^(?P<prefix>.{3}).*\\.(?P<extension>\\d{3})$", "format": "\\g<prefix>.\\g<extension>"}` to produce `SR4.016`. Legacy regexes with named groups are still accepted.

Each row includes `archive_modified_at`, the SFTP modification time of the ZIP in ZIP mode or of the DBF file in direct-file mode, in UTC. It is also the stream's source-defined cursor. SFTP does not provide a portable archive creation timestamp. The legacy `include_archive_mtime` setting is retained for existing configurations and no longer disables this field.

For troubleshooting, set `diagnostic_fields` to field names such as `["RECID"]`. Sync logs report missing/null/blank counts and the first affected row numbers without logging field values.

Configure either `password` or `private_key` authentication. `private_key` must point to a key file available inside the connector container. SFTP host keys are currently accepted on first connection; deploy behind a trusted network or extend the connector to pin known host keys before production use.

## Incremental behavior

For each configured stream, state stores each processed source file's path, remote modification time, and size. New files and files whose size or modification time changes are read again; their records are appended, so updates may re-emit the file's full contents. The non-empty `archive_modified_at` cursor selects the CDK's normal incremental checkpoint reader; file signatures remain the durable state. The state advances after a file is completely read. Directory entries are scanned on each sync; ZIP files are read fully into memory before decompression when `zip_archive` is enabled.

During source discovery the connector reads DBF headers from matching archives or direct files and publishes the discovered DBF columns in the stream schema. If no matching input is present yet, refresh the source schema after files arrive.

## Build and run

From the workspace root:

```sh
docker build -f source_sftp_dbf/Dockerfile -t source-sftp-dbf .
docker run --rm source-sftp-dbf spec
```

Airbyte invokes the image with `spec`, `check`, `discover`, or `read` commands and JSON input on stdin.
