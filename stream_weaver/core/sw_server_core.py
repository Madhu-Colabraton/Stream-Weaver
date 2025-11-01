#!/usr/bin/env python3
import argparse
import atexit
import glob
import json
import os
import re
import signal
import sys
import threading
import time
from collections import namedtuple
from dataclasses import dataclass
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Union

import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, ClusterMetadata
from confluent_kafka.schema_registry import SchemaRegistryClient

# Pre-compile regex patterns (do once at module load)
_PKG_PATTERN = re.compile(r"^\s*package\s+([a-zA-Z0-9_.]+)\s*;", re.MULTILINE)
_MSG_PATTERN = re.compile(r"^\s*(?:message|enum)\s+([A-Za-z0-9_]+)\s*{", re.MULTILINE)

http_debug = False
debug_mode = False

# Cached client properties prepared during backend initialisation.
_KAFKA_CLIENT_PROPERTIES: Dict[str, str] = {}


def get_kafka_client_properties() -> Dict[str, str]:
    """Return a copy of the Kafka client properties cache."""
    return dict(_KAFKA_CLIENT_PROPERTIES)


#  -|--TopicsDictionary---|
#   |                     |-->TopicSubjectsMap
#   |--SubjectsDictionary-|-|
#   |                       |-->SubjectsSchemasMap
#   |--SchemasDictionary----|


##########
@dataclass
class TopicsDictionary:
    id: int
    topic_name: str
    partitions_count: int

    _topics_store: ClassVar[
        Dict[str, "TopicsDictionary"]
    ] = {}  # topic_name -> instance
    _id_to_topic: ClassVar[Dict[int, "TopicsDictionary"]] = {}
    _id_counter: ClassVar[int] = 1

    @classmethod
    def get_or_create(cls, topic_name: str, partitions_count: int):
        if topic_name and not topic_name.startswith(
            "_"
        ):  # Drop topic_name starting with _
            if topic_name in cls._topics_store:
                return cls._topics_store[topic_name], False  # Existing Entry
            instance = cls(cls._id_counter, topic_name, partitions_count)
            cls._topics_store[topic_name] = instance
            cls._id_to_topic[cls._id_counter] = instance
            cls._id_counter += 1
            return instance, True  # New Entry

    @classmethod
    def get_topic(cls, topic_id: int) -> "TopicsDictionary":
        if topic_id in cls._id_to_topic:
            return cls._id_to_topic[topic_id]
        raise KeyError(f"Topic ID {topic_id} not found")

    @classmethod
    def get_topic_by_name(cls, topic_name: str) -> "TopicsDictionary":
        if topic_name in cls._topics_store:
            return cls._topics_store[topic_name]
        raise KeyError(f"Topic '{topic_name}' not found")

    @classmethod
    def get_topic_names(cls) -> List[str]:
        return list(cls._topics_store.keys())

    @classmethod
    def get_topic_name(cls, topic_id: int) -> str:
        if topic_id in cls._id_to_topic:
            return cls._id_to_topic[topic_id].topic_name
        raise KeyError(f"Topic ID {topic_id} not found")

    @classmethod
    def get_topic_id(cls, topic_name: str) -> int:
        if topic_name in cls._topics_store:
            return cls._topics_store[topic_name].id
        raise KeyError(f"Topic '{topic_name}' not found")

    @classmethod
    def get_topic_partitions_count_by_name(cls, topic_name: str) -> int:
        if topic_name in cls._topics_store:
            return cls._topics_store[topic_name].partitions_count
        raise KeyError(f"Topic '{topic_name}' not found")

    @classmethod
    def get_topic_partitions_count(cls, topic_id: int) -> int:
        if topic_id in cls._id_to_topic:
            return cls._id_to_topic[topic_id].partitions_count
        raise KeyError(f"Topic ID {topic_id} not found")

    @classmethod
    def get_all(cls) -> List["TopicsDictionary"]:
        return list(cls._topics_store.values())


##########
@dataclass
class SubjectsDictionary:
    id: int
    subject_name: str

    _subjects_store: ClassVar[
        Dict[str, "SubjectsDictionary"]
    ] = {}  # subject_name -> instance
    _id_to_subject: ClassVar[Dict[int, "SubjectsDictionary"]] = {}
    _id_counter: ClassVar[int] = 1

    @classmethod
    def get_or_create(cls, subject_name: str):
        if subject_name and not subject_name.startswith(
            "_"
        ):  # Drop subject_name starting with _
            if subject_name in cls._subjects_store:
                return cls._subjects_store[subject_name], False  # Existing entry
            instance = cls(cls._id_counter, subject_name)
            cls._subjects_store[subject_name] = instance
            cls._id_to_subject[cls._id_counter] = instance
            cls._id_counter += 1
            return instance, True  # New Entry

    @classmethod
    def get_subject_names(cls) -> List[str]:
        return list(cls._subjects_store.keys())

    @classmethod
    def get_subject_name(cls, subject_id: int) -> str:
        if subject_id in cls._id_to_subject:
            return cls._id_to_subject[subject_id].subject_name
        raise KeyError(f"Subject ID {subject_id} not found")

    @classmethod
    def get_subject(cls, subject_id: int) -> "SubjectsDictionary":
        if subject_id in cls._id_to_subject:
            return cls._id_to_subject[subject_id]
        raise KeyError(f"Subject with ID {subject_id} not found")

    @classmethod
    def get_subject_id(cls, subject_name: str) -> int:
        if subject_name in cls._subjects_store:
            return cls._subjects_store[subject_name].id
        raise KeyError(f"Subject '{subject_name}' not found")

    @classmethod
    def get_all(cls) -> List["SubjectsDictionary"]:
        return list(cls._subjects_store.values())


##########
@dataclass
class TopicSubjectMapping:
    topic_id: int
    subject_id: int
    strategy: str


@dataclass
class TopicSubjectsMap:
    mappings: List[TopicSubjectMapping]

    # Primary index: (topic_id, subject_id) -> strategy
    _topic_subject_to_strategy: ClassVar[Dict[Tuple[int, int], str]] = {}
    # Secondary index: topic_id -> list of subject_ids
    _topic_to_subjects: ClassVar[Dict[int, List[int]]] = {}

    @classmethod
    def add_mapping(cls, topic_id: int, subject_id: int, strategy: str):
        mapping_key = (topic_id, subject_id)
        cls._topic_subject_to_strategy[mapping_key] = strategy
        if topic_id not in cls._topic_to_subjects:
            cls._topic_to_subjects[topic_id] = []
        if subject_id not in cls._topic_to_subjects[topic_id]:
            cls._topic_to_subjects[topic_id].append(subject_id)

    @classmethod
    def get_subjects_for_topic(cls, topic_id: int) -> List[SubjectsDictionary]:
        subject_ids = cls._topic_to_subjects.get(topic_id, [])
        return [SubjectsDictionary.get_subject(sid) for sid in subject_ids]

    @classmethod
    def get_unmapped_topics(cls) -> List[TopicsDictionary]:
        all_topics = TopicsDictionary.get_all()
        mapped_topic_ids = set(cls._topic_to_subjects.keys())
        return [topic for topic in all_topics if topic.id not in mapped_topic_ids]

    @classmethod
    def get_unmapped_subjects(cls) -> List[SubjectsDictionary]:
        all_subjects = SubjectsDictionary.get_all()
        mapped_subject_ids = set()
        for subject_ids in cls._topic_to_subjects.values():
            mapped_subject_ids.update(subject_ids)
        return [
            subject for subject in all_subjects if subject.id not in mapped_subject_ids
        ]

    @classmethod
    def get_all(cls) -> List[Dict]:
        mappings = []
        for topic_id, subject_ids in cls._topic_to_subjects.items():
            for subject_id in subject_ids:
                strategy = cls._topic_subject_to_strategy.get(
                    (topic_id, subject_id), "NNS"
                )
                mappings.append(
                    {
                        "topic_id": topic_id,
                        "subject_id": subject_id,
                        "strategy": strategy,
                    }
                )
        return mappings

    @classmethod
    def get_all_details(cls) -> List[Dict]:
        mappings = []
        for topic_id, subject_ids in cls._topic_to_subjects.items():
            topic_name = TopicsDictionary.get_topic_name(topic_id)
            for subject_id in subject_ids:
                subject_name = SubjectsDictionary.get_subject_name(subject_id)
                strategy = cls._topic_subject_to_strategy.get(
                    (topic_id, subject_id), "NNS"
                )
                mappings.append(
                    {
                        "topic_id": topic_id,
                        "topic_name": topic_name,
                        "subject_id": subject_id,
                        "subject_name": subject_name,
                        "strategy": strategy,
                    }
                )
        return mappings


##########
@dataclass
class SchemasDictionary:
    id: int
    schema_id: int  # Unique schema ID from Schema Registry
    version: int
    schema_name: str
    schema_type: str  # AVRO, PROTOBUF, JSON
    cache_filename: str

    # Multiple indexes for fast lookups
    _id_to_schema: ClassVar[Dict[int, "SchemasDictionary"]] = {}  # id -> schema
    _schema_id_to_schema: ClassVar[
        Dict[int, "SchemasDictionary"]
    ] = {}  # schema_id -> schema
    _id_counter: ClassVar[int] = 1

    @classmethod
    def get_or_create(
        cls,
        schema_id: int,
        version: int,
        schema_name: str,
        schema_type: str,
        cache_filename: str,
    ):
        # Check if already exists by schema_id (unique)
        if schema_id in cls._schema_id_to_schema:
            return cls._schema_id_to_schema[schema_id], False
        # Create new instance
        instance = cls(
            id=cls._id_counter,
            schema_id=schema_id,
            version=version,
            schema_name=schema_name,
            schema_type=schema_type,
            cache_filename=cache_filename,
        )
        # Update all indexes
        cls._id_to_schema[cls._id_counter] = instance
        cls._schema_id_to_schema[schema_id] = instance
        cls._id_counter += 1
        return instance, True

    @classmethod
    def get_schema_metadata(cls, schema_id: int) -> "SchemasDictionary":
        if schema_id in cls._schema_id_to_schema:
            return cls._schema_id_to_schema[schema_id]
        raise KeyError(f"Schema with schema_id {schema_id} not found")

    @classmethod
    def get_schema(cls, schema_id: int) -> str:
        sm = cls.get_schema_metadata(schema_id)
        if os.path.exists(sm.cache_filename):
            content = read_schema(sm.cache_filename)
        else:
            sr_client = get_sr_client()
            schema_detail = sr_client.get_schema(schema_id)
            content = schema_detail.schema_str
            write_schema(sm.cache_filename, content)
        return content

    @classmethod
    def get_all(cls) -> List["SchemasDictionary"]:
        return list(cls._schema_id_to_schema.values())


###########
@dataclass
class SubjectSchemaMapping:
    subject_id: int
    schema_id: int


class SubjectsSchemasMap:
    _subject_to_schemas: ClassVar[
        Dict[int, List[int]]
    ] = {}  # subject_id -> list of schema_ids
    _schema_to_subjects: ClassVar[
        Dict[int, List[int]]
    ] = {}  # schema_id -> list of subject_ids

    @classmethod
    def add_mapping(cls, subject_id: int, schema_id: int):
        # Subject -> Schemas
        if subject_id not in cls._subject_to_schemas:
            cls._subject_to_schemas[subject_id] = []
        if schema_id not in cls._subject_to_schemas[subject_id]:
            cls._subject_to_schemas[subject_id].append(schema_id)

        # Schema -> Subjects
        if schema_id not in cls._schema_to_subjects:
            cls._schema_to_subjects[schema_id] = []
        if subject_id not in cls._schema_to_subjects[schema_id]:
            cls._schema_to_subjects[schema_id].append(subject_id)

    @classmethod
    def get_subjects_for_schema(cls, schema_id: int) -> List[SubjectsDictionary]:
        """Get all subjects using a schema"""
        subject_ids = cls._schema_to_subjects.get(schema_id, [])
        return [SubjectsDictionary.get_subject(sid) for sid in subject_ids]

    @classmethod
    def get_schemas_metadata_for_subject(
        cls, subject_id: int
    ) -> List["SchemasDictionary"]:
        schema_ids = cls._subject_to_schemas.get(subject_id, [])
        if schema_ids:
            return [SchemasDictionary.get_schema_metadata(sid) for sid in schema_ids]
        try:
            cls._load_all_schemas_from_sr(subject_id)
            schema_ids = cls._subject_to_schemas.get(subject_id, [])
            return [SchemasDictionary.get_schema_metadata(sid) for sid in schema_ids]
        except Exception as e:
            # Log error but return empty list instead of crashing
            print(f"Failed to load schemas for subject_id {subject_id}: {e}")
            return []

    @classmethod
    def get_latest_schema_metadata_for_subject(
        cls, subject_id: int
    ) -> SchemasDictionary:
        schemas = cls.get_schemas_metadata_for_subject(subject_id)
        if not schemas:
            raise KeyError(f"No schemas found for subject_id {subject_id}")
        return max(
            schemas, key=lambda s: s.version
        )  # Get version from SchemasDictionary

    @classmethod
    def get_schema_metadata_for_subject_version(
        cls, subject_id: int, version: int
    ) -> "SchemasDictionary":
        schemas = cls.get_schemas_metadata_for_subject(subject_id)
        if not schemas:
            raise KeyError(f"No schemas found for subject_id {subject_id}")
        for schema in schemas:
            if schema.version == version:
                return schema
        raise KeyError(f"Version {version} not found for subject_id {subject_id}")

    @classmethod
    def get_schema_versions_for_subject(cls, subject_id: int) -> List["int"]:
        schemas = cls.get_schemas_metadata_for_subject(subject_id)
        if not schemas:
            raise KeyError(f"No schemas found for subject_id {subject_id}")
        return [schema.version for schema in schemas]

    @classmethod
    def get_subjects_for_topic_and_schema(
        cls, topic_id: int, schema_id: int
    ) -> List[SubjectsDictionary]:
        """Find all subjects for a topic that use a specific schema."""
        matching_subjects = []
        try:
            subjects_for_topic = TopicSubjectsMap.get_subjects_for_topic(topic_id)
            subjects_for_schema = cls.get_subjects_for_schema(schema_id)
            matching_subjects = [
                subject
                for subject in subjects_for_topic
                if subject in subjects_for_schema
            ]
            if not matching_subjects:
                # Build mapping for all subjects
                for subject in subjects_for_topic:
                    try:
                        cls.get_schemas_metadata_for_subject(subject.id)
                    except Exception as e:
                        print(
                            f"Warning: Failed to build mapping for subject_id {subject.id}: {e}"
                        )
                        continue
                # Search again after building
                subjects_for_schema = cls.get_subjects_for_schema(schema_id)
                matching_subjects = [
                    subject
                    for subject in subjects_for_topic
                    if subject in subjects_for_schema
                ]
        except Exception as e:
            print(f"Error in get_subjects_for_topic_and_schema: {e}")
            # ✅ Return empty list even on error
        return matching_subjects  # ✅ Could be [] if no matches found

    @classmethod
    def _load_all_schemas_from_sr(cls, subject_id: int):
        """Load all schema versions for a subject from Schema Registry"""
        sr_client = get_sr_client()
        subject = SubjectsDictionary.get_subject(subject_id)
        sr_client._get_all_versions(subject.subject_name)


def build_topics_dictionary(topic_data: ClusterMetadata):
    if topic_data:
        topics = list(topic_data.topics.keys())
        for t in topics:
            TopicsDictionary.get_or_create(t, len(topic_data.topics[t].partitions))
    return None


def build_subjects_dictionary(subjects: List[str]):
    if subjects:
        for subj in subjects:
            SubjectsDictionary.get_or_create(subj)
    return None


def build_topic_subjects_map():
    topic_data = TopicsDictionary.get_all()
    subject_data = SubjectsDictionary.get_all()
    unmapped_topics = []
    for t in topic_data:
        tns_subject_name = t.topic_name + "-value"
        for s in subject_data:
            if t.topic_name == s.subject_name:
                TopicSubjectsMap.add_mapping(t.id, s.id, "RNS")
            elif tns_subject_name == s.subject_name:
                TopicSubjectsMap.add_mapping(t.id, s.id, "TNS")
            elif "-" in t.topic_name:
                topic, trns_subject_name = t.topic_name.split("-", 1)
                if trns_subject_name == s.subject_name:
                    TopicSubjectsMap.add_mapping(t.id, s.id, "TRNS")
    unmapped_topics = TopicSubjectsMap.get_unmapped_topics()
    if unmapped_topics:
        unmapped_subjects = TopicSubjectsMap.get_unmapped_subjects()
        if unmapped_subjects:
            for t in unmapped_topics:
                for s in unmapped_subjects:
                    if "-key" not in s.subject_name:
                        TopicSubjectsMap.add_mapping(t.id, s.id, "NNS")
    return None


def get_schema_name(schema_str: str) -> Optional[str]:
    try:
        j = json.loads(schema_str)
        if isinstance(j, dict):  # Avro schema
            name = j.get("name")
            if name:
                ns = j.get("namespace")
                return f"{ns}.{name}" if ns else name
            title = j.get("title")  # JSON Schema
            if title:
                return title
            idv = j.get("$id")  # JSON Schema ID
            if idv:
                return idv
        return None
    except (json.JSONDecodeError, AttributeError):
        try:  # Try protobuf if JSON parsing fails
            pkg_match = _PKG_PATTERN.search(schema_str)
            msg_match = _MSG_PATTERN.search(schema_str)
            pkg = pkg_match.group(1) if pkg_match else None
            msg = msg_match.group(1) if msg_match else None
            if msg:
                return f"{pkg}.{msg}" if pkg else msg
        except Exception:
            pass
    return "Unknown"


def read_schema(filename: str):
    with open(filename, "r") as f:
        schema_content = f.read()
    # data = schema_content.decode("utf-8") if isinstance(schema_content, str) else schema_content
    return schema_content


def write_schema(filename: str, schema_content) -> None:
    # data = schema_content.encode("utf-8") if isinstance(schema_content, str) else schema_content
    with open(filename, "w") as f:
        #    f.write(data)
        f.write(schema_content)


def build_schemas_dictionary(subject, subject_detail, cache_dir):
    schema_raw = subject_detail.schema.schema_str
    schema_id = subject_detail.schema_id
    version = subject_detail.version
    schema_name = get_schema_name(schema_raw).strip().replace(" ", "_")
    schema_type = subject_detail.schema.schema_type
    subject_id = SubjectsDictionary.get_subject_id(subject)
    cache_filename = f"{cache_dir}/{schema_id}.{schema_type}.sch_cache"
    write_schema(cache_filename, schema_raw)
    SchemasDictionary.get_or_create(
        schema_id, version, schema_name, schema_type, cache_filename
    )
    SubjectsSchemasMap.add_mapping(subject_id, schema_id)
    return None


##############
class SRClient:
    def __init__(self, props: dict, cache_path: str):
        self.sr_conf = props
        self.cache_dir = cache_path
        self._session = None
        self._setup_cleanup_handlers()
        self._initialize_connection()

    def _initialize_connection(self):
        try:
            self._session = SchemaRegistryClient(
                self.sr_conf
            )  # Store as instance variable
        except Exception as e:
            raise Exception(f"Failed to create SR client: {e}") from e

    def cleanup(self):
        """Perform cleanup tasks"""
        if self._session:
            clean_cache_files(self.cache_dir)
            if hasattr(self._session, "close"):
                self._session.close()
            self._session = None
            # TODO Similar cleanup logic needed in Producer and Consumer modules
        print("SRClient cleanup completed")

    def _setup_cleanup_handlers(self):
        """Register cleanup handlers for graceful shutdown"""
        signal.signal(signal.SIGINT, self._signal_handler)  # CTRL-C
        signal.signal(signal.SIGTERM, self._signal_handler)  # Termination
        atexit.register(self.cleanup)  # Normal exit

    def _signal_handler(self, signum, frame):
        """Handle termination signals"""
        print(f"\nReceived signal {signum}, shutting down gracefully...")
        self.cleanup()
        sys.exit(0)

    def get_subjects(self) -> List[str]:
        try:
            subjects = SubjectsDictionary.get_subject_names()
            if not subjects:
                subjects = self._session.get_subjects()  # Use self._session
            return subjects
        except Exception as e:
            raise Exception(f"Failed to get subjects: {e}") from e

    def get_versions(self, subject: str) -> List[int]:
        try:
            return self._session.get_versions(subject)
        except Exception as e:
            raise Exception(
                f"Failed to get versions for subject {subject} : {e}"
            ) from e

    def get_version(self, subject: str, version: int):
        try:
            subject_detail = self._session.get_version(subject, version)
            build_schemas_dictionary(subject, subject_detail, self.cache_dir)
            return subject_detail
        except Exception as e:
            raise Exception(
                f"Failed to retrieve schema for subject {subject} version {version} : {e}"
            ) from e

    def get_latest_version(self, subject: str):
        try:
            subject_detail = self._session.get_latest_version(subject)
            build_schemas_dictionary(subject, subject_detail, self.cache_dir)
            return subject_detail
        except Exception as e:
            raise Exception(
                f"Failed to retrieve version schema for subject {subject} version : {e}"
            ) from e

    def _get_all_versions(self, subject: str):
        try:
            versions = self._session.get_versions(subject)
            for version in reversed(versions):
                subject_detail = self._session.get_version(subject, version)
                build_schemas_dictionary(subject, subject_detail, self.cache_dir)
        except Exception as e:
            raise Exception(
                f"Failed to retrieve all versions schema for subject {subject} : {e}"
            ) from e

    def get_schema(self, schema_id: int):
        try:
            schema_detail = self._session.get_schema(schema_id)
            return schema_detail
        except Exception as e:
            raise Exception(
                f"Failed to retrieve schema for schema_id {schema_id}  : {e}"
            ) from e


# Global instance
_sr_client_instance: Optional[SRClient] = None


def initialize_sr_client(props: dict, cache_path: str):
    global _sr_client_instance
    _sr_client_instance = SRClient(props, cache_path)
    return _sr_client_instance


def get_sr_client() -> SRClient:
    return _sr_client_instance


def build_kafka_conf_from_props(props):
    conf = {}
    for key in (
        "bootstrap.servers",
        "security.protocol",
        "sasl.mechanisms",
        "sasl.username",
        "sasl.password",
        "ssl.ca.location",
    ):
        if key in props:
            conf[key] = props[key]
    if "bootstrap.servers" not in conf:
        for alt in ("client.bootstrap.servers", "broker.list"):
            if alt in props:
                conf["bootstrap.servers"] = props[alt]
                break
    conf["ssl.endpoint.identification.algorithm"] = (
        "none"  # skip hostname verification when safe
    )
    return conf


def build_sr_conf_from_props(props):
    conf = {}
    conf["url"] = (
        props.get("schema.registry.url")
        or props.get("schema.registry.uri")
        or props.get("schema.registry")
    )
    auth_info = (
        props.get("schema.registry.basic.auth.user.info")
        or props.get("basic.auth.user.info")
        or props.get("schema.registry.basic.auth")
    )
    if auth_info:
        conf["basic.auth.user.info"] = auth_info
    defaults = {
        "max.retries": 5,
        "retries.wait.ms": 2000,
        "retries.max.wait.ms": 30000,
        "cache.capacity": 2000,
    }
    conf.update(defaults)
    # Override with props if they exist and are valid
    for key in defaults.keys():
        value = props.get(key)
        if value is not None:
            try:
                conf[key] = int(value)
            except (ValueError, TypeError):
                print(
                    f"Warning: Invalid value for {key}: '{value}', using default: {defaults[key]}"
                )
    return conf


def clean_cache_files(directory):
    # Remove all *.sch_cache files (only for existing directory)
    pattern = os.path.join(directory, "*.sch_cache")
    cache_files = glob.glob(pattern)
    if cache_files:
        for file_path in cache_files:
            try:
                os.remove(file_path)
            except Exception as e:
                print(f"Error removing {file_path}: {e}")  # Continue with other files
    return None


def initialize_backend(properties: str, dirpath: str):
    errStr = None
    kafka_conf = {}
    sr_conf = {}

    cache_dir = dirpath + "/tmpSchCache/" if dirpath else "./tmpSchCache/"
    cache_dir = os.path.abspath(cache_dir)
    client_properties = os.path.abspath(properties)

    try:
        # Moving AdminClient() top of the block to allow librdkafka to populate cache
        errStr = f"Failed to read properties file: {client_properties}"
        props = read_properties(client_properties)
        global _KAFKA_CLIENT_PROPERTIES
        kafka_conf = build_kafka_conf_from_props(props)
        errStr = "Failed to create Kafka AdminClient"
        admin = AdminClient(kafka_conf)
        try:  # Warm-up fetch (non-blocking, small timeout)
            _ = admin.list_topics(timeout=1)
        except Exception:
            pass  # populates cache even if timeout occurs

        errStr = "Failed to create/cleanup cache directory"
        _KAFKA_CLIENT_PROPERTIES = dict(kafka_conf)
        if not os.path.isdir(cache_dir):
            os.makedirs(cache_dir, exist_ok=True)
        else:
            if not os.access(
                cache_dir, os.W_OK
            ):  # Should have write permissions to create cache files
                raise Exception(f"No write permission for directory: {cache_dir}")
            clean_cache_files(cache_dir)

        errStr = "Failed to initialise SR Client"
        sr_conf = build_sr_conf_from_props(props)
        initialize_sr_client(sr_conf, cache_dir)  # Sets global instance
        sr_client = get_sr_client()  # ✅ Get the singleton instance
        errStr = "Failed to get subjects"
        subjects = sr_client.get_subjects()

        errStr = "Failed to list Kafka topics"
        # Build TopicsDictionary by retrieving topics from cluster
        topic_data = admin.list_topics(timeout=10)
        build_topics_dictionary(topic_data)
        build_subjects_dictionary(subjects)
        build_topic_subjects_map()
        del admin  # we no longer need AdminClient() instance
    except Exception as e:
        raise Exception(f"{errStr} : {e}") from e


def read_properties(path):
    props = {}
    with open(path, "r", encoding="utf-8") as fh:
        for raw in fh:
            line = raw.strip()
            if not line or line[0] in "#!/":
                continue
            if "=" in line:
                k, v = line.split("=", 1)
            elif ":" in line:
                k, v = line.split(":", 1)
            else:
                continue
            props[k.strip()] = v.strip()
    return props


def setup_global_shutdown_handler():
    """Setup global shutdown handler for entire application"""

    def shutdown_handler(signum, frame):
        print(f"\n🛑 Application shutdown requested (signal {signum})")
        print("Performing cleanup...")
        # Cleanup all components in order
        if "_sr_client_instance" in globals() and _sr_client_instance is not None:
            _sr_client_instance.cleanup()
        else:
            print("ℹ️ No schema registry client initialised; skipping cleanup.")
        # Add other cleanup tasks as needed
        print("✅ Cleanup completed")
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown_handler)  # CTRL-C
    signal.signal(signal.SIGTERM, shutdown_handler)  # kill command
