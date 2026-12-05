from __future__ import annotations

import codecs
import io
import json
import logging
import re
import sys
import stat
import tempfile
import zipfile
from collections.abc import Iterator, Mapping, MutableMapping
from datetime import datetime, timezone
from typing import Any

import paramiko
from airbyte_cdk.models import SyncMode
from airbyte_cdk.sources import AbstractSource
from airbyte_cdk.sources.streams import Stream
from dbfread import DBF


class ArchiveDBFStream(Stream):
    """One logical Airbyte stream backed by matching SFTP DBF files or ZIP members."""

    def __init__(self, config: Mapping[str, Any], rule: Mapping[str, Any]):
        self.config = config
        self.rule = rule
        self._name = str(rule["stream_name"])
        self.zip_archive = bool(config.get("zip_archive", True))
        self.encoding = str(config.get("encoding", "cp866"))
        codecs.lookup(self.encoding)
        self.dbf_pattern = re.compile(str(rule["dbf_pattern"]))
        filename_regex = rule.get("filename_regex")
        self.filename_regex = re.compile(str(filename_regex)) if filename_regex else None
        self.dbf_filename_regex, self.dbf_filename_fields = self._compile_dbf_filename_config(
            rule.get("dbf_filename_regex")
        )
        self._state: dict[str, dict[str, Any]] = {}
        self._schema: Mapping[str, Any] | None = None

    @property
    def name(self) -> str:
        return self._name

    @property
    def json_schema(self) -> Mapping[str, Any]:
        return self.get_json_schema()

    def get_json_schema(self) -> Mapping[str, Any]:
        if self._schema is None:
            self._schema = self._discover_schema()
        return self._schema

    def _discover_schema(self) -> Mapping[str, Any]:
        """Read matching DBF headers from remote ZIPs or directly from SFTP."""
        properties: dict[str, Any] = {}
        client, sftp = self._connect()
        try:
            folder = str(self.config["remote_directory"]).rstrip("/") or "/"
            for entry in sftp.listdir_attr(folder):
                if entry.st_mode is not None and stat.S_ISDIR(entry.st_mode):
                    continue
                remote_path = f"{folder.rstrip('/')}/{entry.filename}"
                if self.zip_archive:
                    if not entry.filename.lower().endswith(".zip"):
                        continue
                    with sftp.open(remote_path, "rb") as remote_file:
                        archive_bytes = remote_file.read()
                    try:
                        with zipfile.ZipFile(io.BytesIO(archive_bytes)) as zf:
                            for info in zf.infolist():
                                if info.is_dir():
                                    continue
                                dbf_basename = info.filename.rsplit("/", 1)[-1]
                                if self.dbf_pattern.search(dbf_basename):
                                    self._add_dbf_fields(properties, zf.read(info))
                    except zipfile.BadZipFile:
                        self.logger.warning("Skipping invalid ZIP while discovering schema: %s", remote_path)
                elif self.dbf_pattern.search(entry.filename):
                    with sftp.open(remote_path, "rb") as remote_file:
                        self._add_dbf_fields(properties, remote_file.read())
        finally:
            sftp.close()
            client.close()

        if self.zip_archive and self.filename_regex:
            for field in self.filename_regex.groupindex:
                properties.setdefault(field, {"type": "string"})
        if self.dbf_filename_regex:
            for field in self.dbf_filename_regex.groupindex:
                properties.setdefault(field, {"type": "string"})
        for field in self.dbf_filename_fields:
            properties.setdefault(field, {"type": "string"})
        # This is the real, non-empty cursor field required by the Python CDK.
        # The archive signature itself remains in state, so changes to either mtime
        # or size cause the whole archive to be re-read on the next incremental sync.
        properties.setdefault("archive_modified_at", {"type": "string", "format": "date-time"})
        return {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": properties,
            "additionalProperties": False,
        }

    @staticmethod
    def _compile_dbf_filename_config(raw: Any) -> tuple[re.Pattern[str] | None, dict[str, tuple[re.Pattern[str], str | None]]]:
        """Accept the legacy named-group regex or a JSON field-to-regex map."""
        if not raw:
            return None, {}

        if isinstance(raw, str):
            value = raw.strip()
            if value.startswith("{"):
                try:
                    raw = json.loads(value)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"dbf_filename_regex must be valid JSON: {exc}") from exc
            else:
                legacy_regex = re.compile(value)
                if not legacy_regex.groupindex:
                    raise ValueError(
                        "Legacy dbf_filename_regex must contain named groups, or provide a JSON object mapping field names to regexes."
                    )
                return legacy_regex, {}

        if not isinstance(raw, Mapping):
            raise ValueError("dbf_filename_regex must be a JSON object mapping output fields to regexes.")

        fields: dict[str, tuple[re.Pattern[str], str | None]] = {}
        for field, definition in raw.items():
            field_name = str(field)
            if not field_name:
                raise ValueError("dbf_filename_regex JSON keys must be non-empty output field names.")

            if isinstance(definition, str):
                pattern = re.compile(definition)
                if pattern.groups > 1:
                    raise ValueError(
                        f"Regex for {field_name!r} has multiple capture groups; use an object with 'pattern' and 'format' to combine them."
                    )
                fields[field_name] = (pattern, None)
            elif isinstance(definition, Mapping):
                pattern_text = definition.get("pattern")
                output_format = definition.get("format")
                if not isinstance(pattern_text, str) or not pattern_text:
                    raise ValueError(f"Regex definition for {field_name!r} requires a non-empty 'pattern'.")
                if not isinstance(output_format, str):
                    raise ValueError(f"Regex definition for {field_name!r} requires a string 'format'.")
                pattern = re.compile(pattern_text)
                if pattern.groups == 0:
                    raise ValueError(f"Regex definition for {field_name!r} must capture values used by 'format'.")
                fields[field_name] = (pattern, output_format)
            else:
                raise ValueError(
                    f"Regex definition for {field_name!r} must be a regex string or an object with 'pattern' and 'format'."
                )

        return None, fields

    def _extract_dbf_filename_fields(self, basename: str) -> dict[str, str]:
        if self.dbf_filename_regex:
            match = self.dbf_filename_regex.search(basename)
            return (
                {key: value for key, value in match.groupdict().items() if value is not None}
                if match else {}
            )

        result: dict[str, str] = {}
        for field, (pattern, output_format) in self.dbf_filename_fields.items():
            match = pattern.search(basename)
            if not match:
                continue
            if output_format is not None:
                value = match.expand(output_format)
            elif pattern.groups == 1:
                value = match.group(1)
            else:
                value = match.group(0)
            if value is not None:
                result[field] = str(value)
        return result

    def _add_dbf_fields(self, properties: dict[str, Any], payload: bytes) -> None:
        with tempfile.NamedTemporaryFile(suffix=".dbf") as dbf_file:
            dbf_file.write(payload)
            dbf_file.flush()
            table = DBF(dbf_file.name, encoding=self.encoding, char_decode_errors="replace",
                        ignore_missing_memofile=True)
            for field in table.fields:
                properties.setdefault(field.name, {"type": ArchiveDBFStream._json_type(field)})

    @staticmethod
    def _json_type(field: Any) -> str:
        field_types = {
            "C": "string", "M": "string", "G": "string", "P": "string",
            "D": "string", "L": "boolean", "N": "number", "F": "number",
            "I": "integer", "Y": "number", "B": "number", "T": "string",
            "+": "integer",
        }
        if field.type == "N" and not field.decimal_count:
            return "integer"
        return field_types.get(field.type, "string")

    @property
    def supports_incremental(self) -> bool:
        return True

    @property
    def source_defined_cursor(self) -> bool:
        # Incrementality is based on changed ZIP archives tracked in state,
        # not on a column inside every DBF row.
        return True

    @property
    def cursor_field(self) -> list[str]:
        # A non-empty cursor field keeps the CDK on its normal incremental
        # checkpoint reader. With an empty cursor and a non-empty custom state,
        # the CDK treats the stream as resumable full refresh and replays
        # read_records() until state becomes empty.
        return ["archive_modified_at"]

    @property
    def primary_key(self) -> None:
        return None

    @property
    def state(self) -> MutableMapping[str, Any]:
        return {"archives": self._state}

    @state.setter
    def state(self, value: MutableMapping[str, Any]) -> None:
        archives = value.get("archives", {}) if isinstance(value, Mapping) else {}
        self._state = dict(archives) if isinstance(archives, Mapping) else {}

    def stream_slices(self, *, sync_mode: SyncMode, cursor_field: list[str] | None = None,
                      stream_state: Mapping[str, Any] | None = None) -> Iterator[Mapping[str, Any] | None]:
        # A single slice makes the state checkpoint atomic for this stream.
        yield {}

    def read_records(self, sync_mode: SyncMode, cursor_field: list[str] | None = None,
                     stream_slice: Mapping[str, Any] | None = None,
                     stream_state: Mapping[str, Any] | None = None) -> Iterator[Mapping[str, Any]]:
        state = self._state if sync_mode == SyncMode.incremental else {}
        inputs = self._list_inputs()
        for item in inputs:
            key = item["path"]
            signature = {"mtime": item["mtime"], "size": item["size"]}
            if state.get(key) == signature:
                continue
            # Do not mark a file complete until all matching rows were yielded.
            if self.zip_archive:
                yield from self._read_archive(item)
            else:
                yield from self._read_direct_dbf(item)
            self._state[key] = signature

    def _connect(self) -> tuple[paramiko.SSHClient, paramiko.SFTPClient]:
        client = paramiko.SSHClient()
        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        options: dict[str, Any] = {
            "hostname": self.config["host"],
            "port": int(self.config.get("port", 22)),
            "username": self.config["username"],
            "timeout": int(self.config.get("timeout_seconds", 30)),
        }
        if self.config.get("password"):
            options["password"] = self.config["password"]
        if self.config.get("private_key"):
            options["key_filename"] = self.config["private_key"]
        if self.config.get("private_key_passphrase"):
            options["passphrase"] = self.config["private_key_passphrase"]
        client.connect(**options)
        return client, client.open_sftp()

    def _list_inputs(self) -> list[dict[str, Any]]:
        client, sftp = self._connect()
        try:
            folder = str(self.config["remote_directory"]).rstrip("/") or "/"
            result = []
            for entry in sftp.listdir_attr(folder):
                if entry.st_mode is not None and stat.S_ISDIR(entry.st_mode):
                    continue
                if self.zip_archive:
                    matches = entry.filename.lower().endswith(".zip")
                else:
                    matches = bool(self.dbf_pattern.search(entry.filename))
                if not matches:
                    continue
                result.append({"path": f"{folder.rstrip('/')}/{entry.filename}",
                               "name": entry.filename,
                               "mtime": int(entry.st_mtime), "size": int(entry.st_size)})
            return sorted(result, key=lambda a: a["path"])
        finally:
            sftp.close()
            client.close()

    def _read_archive(self, item: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
        remote_path = str(item["path"])
        client, sftp = self._connect()
        try:
            with sftp.open(remote_path, "rb") as remote_file:
                payload = remote_file.read()
        finally:
            sftp.close()
            client.close()
        archive_name = str(item["name"])
        captures: dict[str, str] = {}
        if self.filename_regex:
            match = self.filename_regex.search(archive_name)
            if match:
                captures = {key: value for key, value in match.groupdict().items() if value is not None}
        with zipfile.ZipFile(io.BytesIO(payload)) as zf:
            for info in zf.infolist():
                if info.is_dir():
                    continue
                dbf_basename = info.filename.rsplit("/", 1)[-1]
                if not self.dbf_pattern.search(dbf_basename):
                    continue
                dbf_captures = self._extract_dbf_filename_fields(dbf_basename)
                overlapping = captures.keys() & dbf_captures.keys()
                if overlapping:
                    raise ValueError(f"Filename capture fields are duplicated across ZIP and DBF regexes: {sorted(overlapping)}")
                file_captures = {**captures, **dbf_captures}
                yield from self._read_dbf_payload(
                    zf.read(info), dbf_basename, archive_name, int(item["mtime"]), file_captures
                )

    def _read_direct_dbf(self, item: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
        client, sftp = self._connect()
        try:
            with sftp.open(str(item["path"]), "rb") as remote_file:
                payload = remote_file.read()
        finally:
            sftp.close()
            client.close()

        dbf_basename = str(item["name"])
        captures = self._extract_dbf_filename_fields(dbf_basename)
        yield from self._read_dbf_payload(
            payload, dbf_basename, None, int(item["mtime"]), captures
        )

    def _read_dbf_payload(self, payload: bytes, dbf_basename: str, archive_name: str | None,
                          source_mtime: int, file_captures: Mapping[str, str]) -> Iterator[Mapping[str, Any]]:
        label = f"archive={archive_name} member={dbf_basename}" if archive_name else f"file={dbf_basename}"
        self.logger.info("Starting DBF read: %s", label)
        with tempfile.NamedTemporaryFile(suffix=".dbf") as dbf_file:
            dbf_file.write(payload)
            dbf_file.flush()
            table = DBF(dbf_file.name, encoding=self.encoding, char_decode_errors="replace",
                        ignore_missing_memofile=True)
            diagnostic_fields = [str(name) for name in self.config.get("diagnostic_fields", [])]
            diagnostics = {name: {"missing": 0, "null_or_blank": 0, "first_rows": []}
                           for name in diagnostic_fields}
            row_count = 0
            completed = False
            try:
                for row_number, row in enumerate(table, start=1):
                    row_count = row_number
                    for field, result in diagnostics.items():
                        if field not in row:
                            result["missing"] += 1
                        elif row[field] is None or (isinstance(row[field], str) and not row[field].strip()):
                            result["null_or_blank"] += 1
                            if len(result["first_rows"]) < 10:
                                result["first_rows"].append(row_number)
                    record = dict(row)
                    for field, value in file_captures.items():
                        if field in record:
                            raise ValueError(f"Filename capture field {field!r} collides with a DBF column in {dbf_basename}")
                        record[field] = value
                    record["archive_modified_at"] = datetime.fromtimestamp(
                        source_mtime, tz=timezone.utc
                    ).isoformat()
                    yield record
                completed = True
            finally:
                self.logger.info(
                    "DBF read ended: %s rows_yielded=%d completed=%s", label, row_count, completed,
                )
                if diagnostics:
                    self.logger.info(
                        "DBF diagnostics for %s: rows_seen=%d, fields=%s",
                        label, row_count, diagnostics,
                    )


class SourceSftpDbf(AbstractSource):
    def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]) -> tuple[bool, Any]:
        client = None
        sftp = None
        try:
            codecs.lookup(str(config.get("encoding", "cp866")))
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            opts: dict[str, Any] = {"hostname": config["host"], "port": int(config.get("port", 22)),
                                    "username": config["username"], "timeout": int(config.get("timeout_seconds", 30))}
            if config.get("password"):
                opts["password"] = config["password"]
            if config.get("private_key"):
                opts["key_filename"] = config["private_key"]
            if config.get("private_key_passphrase"):
                opts["passphrase"] = config["private_key_passphrase"]
            client.connect(**opts)
            sftp = client.open_sftp()
            sftp.listdir(str(config["remote_directory"]))
            self._rules(config)
            return True, None
        except Exception as exc:
            return False, str(exc)
        finally:
            if sftp:
                sftp.close()
            if client:
                client.close()

    @staticmethod
    def _rules(config: Mapping[str, Any]) -> list[Mapping[str, Any]]:
        raw = config.get("rules", [])
        rules = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(rules, list) or not rules:
            raise ValueError("rules must be a non-empty JSON array")
        names: set[str] = set()
        for rule in rules:
            if not all(rule.get(k) for k in ("dbf_pattern", "stream_name")):
                raise ValueError("Each rule requires dbf_pattern and stream_name")
            re.compile(rule["dbf_pattern"])
            zip_regex = None
            if rule.get("filename_regex"):
                zip_regex = re.compile(rule["filename_regex"])
                if not zip_regex.groupindex:
                    raise ValueError("filename_regex must contain named groups, e.g. (?P<region>...) ")
            dbf_regex, dbf_fields = ArchiveDBFStream._compile_dbf_filename_config(
                rule.get("dbf_filename_regex")
            )
            dbf_field_names = set(dbf_regex.groupindex) if dbf_regex else set(dbf_fields)
            if zip_regex:
                overlap = zip_regex.groupindex.keys() & dbf_field_names
                if overlap:
                    raise ValueError(f"Capture field names must differ between ZIP and DBF regexes: {sorted(overlap)}")
            if rule["stream_name"] in names:
                raise ValueError(f"Duplicate stream_name: {rule['stream_name']}")
            names.add(rule["stream_name"])
        return rules

    def streams(self, config: Mapping[str, Any]) -> list[Stream]:
        return [ArchiveDBFStream(config, rule) for rule in self._rules(config)]


if __name__ == "__main__":
    from airbyte_cdk.entrypoint import launch
    launch(SourceSftpDbf(), sys.argv[1:])
