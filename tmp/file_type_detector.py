#!/usr/bin/env python3
"""
Messaging Format File Detector
Detects files related to messaging/streaming standards (Kafka, Avro, Protobuf, etc.)
Determines if files contain schema, data, or both for appropriate processing
"""

import json
import yaml
import re
from pathlib import Path
from enum import Enum
from dataclasses import dataclass
from typing import Optional, Dict, Any


class ContentType(Enum):
    """Type of content in the file"""
    SCHEMA = "schema"              # Pure schema definition
    DATA = "data"                  # Pure data/payload
    SCHEMA_DATA = "schema+data"    # Both schema and data
    UNKNOWN = "unknown"            # Cannot determine


class MessagingStandard(Enum):
    """Supported messaging/streaming standards"""
    AVRO = "Apache Avro"
    PROTOBUF = "Protocol Buffers"
    JSON_SCHEMA = "JSON Schema"
    JSON = "JSON (RFC 8259 / ECMA-404)"
    YAML = "YAML"
    ASYNC_API = "AsyncAPI"
    OPEN_API = "OpenAPI/Swagger"
    KAFKA_CONNECT = "Kafka Connect"
    THRIFT = "Apache Thrift"
    GRPC = "gRPC"
    UNKNOWN = "Unknown"


@dataclass
class DetectionResult:
    """Result of file detection"""
    is_messaging_format: bool           # True if it's a recognized messaging format
    standard: MessagingStandard         # Which standard it follows
    content_type: ContentType           # Schema, data, or both
    metadata: Dict[str, Any]            # Additional details
    filepath: str                       # File path
    filename: str                       # File name
    file_size: int                      # Size in bytes
    
    def should_process(self) -> bool:
        """Returns True if this file should be processed by messaging handlers"""
        return self.is_messaging_format and self.standard != MessagingStandard.UNKNOWN
    
    def get_processor_hint(self) -> Optional[str]:
        """Suggests which processor/library to use"""
        if not self.should_process():
            return None
        
        processors = {
            MessagingStandard.AVRO: {
                ContentType.SCHEMA: "fastavro.schema / avro.schema",
                ContentType.DATA: "fastavro.reader", 
                ContentType.SCHEMA_DATA: "fastavro.reader"
            },
            MessagingStandard.PROTOBUF: {
                ContentType.SCHEMA: "protobuf compiler (protoc)",
                ContentType.DATA: "google.protobuf / protobuf"
            },
            MessagingStandard.JSON_SCHEMA: {
                ContentType.SCHEMA: "jsonschema.validators / ajv"
            },
            MessagingStandard.JSON: {
                ContentType.SCHEMA: "json.loads (for schema definitions)",
                ContentType.DATA: "json.loads / orjson / ujson",
                ContentType.SCHEMA_DATA: "json.loads"
            },
            MessagingStandard.YAML: {
                ContentType.SCHEMA: "yaml.safe_load / ruamel.yaml",
                ContentType.DATA: "yaml.safe_load / ruamel.yaml",
                ContentType.SCHEMA_DATA: "yaml.safe_load"
            },
            MessagingStandard.ASYNC_API: {
                ContentType.SCHEMA: "asyncapi parser / @asyncapi/parser"
            },
            MessagingStandard.OPEN_API: {
                ContentType.SCHEMA: "openapi-spec-validator / swagger-parser"
            },
            MessagingStandard.KAFKA_CONNECT: {
                ContentType.SCHEMA_DATA: "kafka-python / confluent-kafka"
            },
            MessagingStandard.THRIFT: {
                ContentType.SCHEMA: "thrift compiler",
                ContentType.DATA: "thrift"
            },
            MessagingStandard.GRPC: {
                ContentType.SCHEMA: "protoc with grpc plugin",
                ContentType.DATA: "grpcio"
            }
        }
        
        return processors.get(self.standard, {}).get(self.content_type)


class MessagingFileDetector:
    """Detects files related to messaging/streaming standards"""
    
    def __init__(self, filepath):
        self.filepath = Path(filepath)
        
    def detect(self) -> DetectionResult:
        """Main detection method"""
        if not self.filepath.exists():
            raise FileNotFoundError(f"File not found: {self.filepath}")
        
        with open(self.filepath, 'rb') as f:
            raw_content = f.read()
        
        # Try text-based formats first
        try:
            text_content = raw_content.decode('utf-8')
            result = self._detect_text_format(text_content)
            if result:
                return result
        except UnicodeDecodeError:
            pass
        
        # Try binary formats
        result = self._detect_binary_format(raw_content)
        if result:
            return result
        
        # Not a recognized messaging format
        return DetectionResult(
            is_messaging_format=False,
            standard=MessagingStandard.UNKNOWN,
            content_type=ContentType.UNKNOWN,
            metadata={'note': 'Not a recognized messaging format'},
            filepath=str(self.filepath),
            filename=self.filepath.name,
            file_size=len(raw_content)
        )
    
    def _detect_text_format(self, content: str) -> Optional[DetectionResult]:
        """Detect text-based messaging formats"""
        
        # Try Avro Schema first (most specific JSON format)
        result = self._check_avro_schema(content)
        if result:
            return result
        
        # Try JSON Schema (before general JSON)
        result = self._check_json_schema(content)
        if result:
            return result
        
        # Try YAML-based formats
        result = self._check_asyncapi(content)
        if result:
            return result
        
        result = self._check_openapi(content)
        if result:
            return result
        
        result = self._check_yaml_schema(content)
        if result:
            return result
        
        # Try Kafka Connect format
        result = self._check_kafka_connect(content)
        if result:
            return result
        
        # Try Protocol Buffer definition
        result = self._check_proto_definition(content)
        if result:
            return result
        
        # Try Thrift definition
        result = self._check_thrift_definition(content)
        if result:
            return result
        
        # Check for general JSON data (after all specific JSON formats)
        result = self._check_json_data(content)
        if result:
            return result
        
        # Check for general YAML data (after all specific YAML formats)
        result = self._check_yaml_data(content)
        if result:
            return result
        
        return None
    
    def _detect_binary_format(self, raw_content: bytes) -> Optional[DetectionResult]:
        """Detect binary messaging formats"""
        
        # Check Avro Object Container Format
        result = self._check_avro_binary(raw_content)
        if result:
            return result
        
        # Check Protocol Buffer binary
        result = self._check_protobuf_binary(raw_content)
        if result:
            return result
        
        return None
    
    def _parse_json_with_comments(self, content: str) -> Optional[dict]:
        """Parse JSON that may contain C-style or C++-style comments"""
        try:
            # Try standard JSON first
            return json.loads(content)
        except json.JSONDecodeError:
            pass
        
        # Remove comments and try again
        try:
            # Remove C++-style comments (// ...)
            lines = content.split('\n')
            cleaned_lines = []
            
            for line in lines:
                # Find // outside of strings
                in_string = False
                escape_next = False
                comment_start = -1
                
                for i, char in enumerate(line):
                    if escape_next:
                        escape_next = False
                        continue
                    
                    if char == '\\':
                        escape_next = True
                        continue
                    
                    if char == '"' and not escape_next:
                        in_string = not in_string
                    
                    if not in_string and i < len(line) - 1:
                        if line[i:i+2] == '//':
                            comment_start = i
                            break
                
                if comment_start >= 0:
                    cleaned_lines.append(line[:comment_start])
                else:
                    cleaned_lines.append(line)
            
            content_no_cpp = '\n'.join(cleaned_lines)
            
            # Remove C-style comments (/* ... */)
            content_no_c = re.sub(r'/\*.*?\*/', '', content_no_cpp, flags=re.DOTALL)
            
            # Try parsing cleaned content
            return json.loads(content_no_c)
            
        except (json.JSONDecodeError, ValueError):
            return None
    
    def _check_avro_schema(self, content: str) -> Optional[DetectionResult]:
        """Check for Avro schema (.avsc)"""
        
        # Parse JSON with comment support
        data = self._parse_json_with_comments(content)
        
        if data and isinstance(data, dict):
            avro_type = data.get('type')
            metadata = {}
            
            # Check for Avro record
            if avro_type == 'record' and ('name' in data or 'fields' in data):
                metadata['schema_type'] = 'record'
                metadata['name'] = data.get('name', 'anonymous')
                metadata['namespace'] = data.get('namespace', '')
                metadata['fields_count'] = len(data.get('fields', []))
                if 'doc' in data:
                    metadata['description'] = data['doc'][:100]  # First 100 chars
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.AVRO,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
            
            # Check for Avro enum
            elif avro_type == 'enum' and 'name' in data and 'symbols' in data:
                metadata['schema_type'] = 'enum'
                metadata['name'] = data.get('name')
                metadata['symbols_count'] = len(data.get('symbols', []))
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.AVRO,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
            
            # Check for other Avro types
            elif avro_type in ['fixed', 'array', 'map']:
                metadata['schema_type'] = avro_type
                if avro_type == 'fixed':
                    metadata['size'] = data.get('size')
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.AVRO,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
        
        return None
    
    def _check_json_schema(self, content: str) -> Optional[DetectionResult]:
        """Check for JSON Schema"""
        data = self._parse_json_with_comments(content)
        
        if data and isinstance(data, dict):
            metadata = {}
            
            # Strong indicator: $schema keyword
            if '$schema' in data:
                schema_url = data['$schema']
                metadata['schema_url'] = schema_url
                
                # Extract version
                if 'draft-07' in schema_url:
                    metadata['version'] = 'Draft 07'
                elif 'draft/2020-12' in schema_url:
                    metadata['version'] = 'Draft 2020-12'
                elif 'draft/2019-09' in schema_url:
                    metadata['version'] = 'Draft 2019-09'
                elif 'draft-04' in schema_url:
                    metadata['version'] = 'Draft 04'
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.JSON_SCHEMA,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
            
            # Secondary indicators
            strong_indicators = ['definitions', 'properties', '$defs']
            strong_count = sum(1 for key in strong_indicators if key in data)
            
            if strong_count >= 2 or (strong_count >= 1 and 'type' in data):
                metadata['indicators'] = [k for k in strong_indicators if k in data]
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.JSON_SCHEMA,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
        
        return None
    
    def _check_asyncapi(self, content: str) -> Optional[DetectionResult]:
        """Check for AsyncAPI specification"""
        try:
            # Try YAML first
            data = yaml.safe_load(content)
            
            if isinstance(data, dict) and 'asyncapi' in data:
                metadata = {
                    'version': data.get('asyncapi'),
                    'title': data.get('info', {}).get('title', ''),
                    'channels_count': len(data.get('channels', {}))
                }
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.ASYNC_API,
                    content_type=ContentType.SCHEMA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
        except yaml.YAMLError:
            pass
        
        return None
    
    def _check_openapi(self, content: str) -> Optional[DetectionResult]:
        """Check for OpenAPI/Swagger specification"""
        try:
            # Try YAML first (more common for OpenAPI)
            data = yaml.safe_load(content)
            
            if isinstance(data, dict):
                # OpenAPI 3.x
                if 'openapi' in data and 'paths' in data:
                    metadata = {
                        'version': data.get('openapi'),
                        'title': data.get('info', {}).get('title', ''),
                        'paths_count': len(data.get('paths', {}))
                    }
                    
                    return DetectionResult(
                        is_messaging_format=True,
                        standard=MessagingStandard.OPEN_API,
                        content_type=ContentType.SCHEMA,
                        metadata=metadata,
                        filepath=str(self.filepath),
                        filename=self.filepath.name,
                        file_size=self.filepath.stat().st_size
                    )
                
                # Swagger 2.0
                elif 'swagger' in data and 'paths' in data:
                    metadata = {
                        'version': data.get('swagger'),
                        'title': data.get('info', {}).get('title', ''),
                        'paths_count': len(data.get('paths', {}))
                    }
                    
                    return DetectionResult(
                        is_messaging_format=True,
                        standard=MessagingStandard.OPEN_API,
                        content_type=ContentType.SCHEMA,
                        metadata=metadata,
                        filepath=str(self.filepath),
                        filename=self.filepath.name,
                        file_size=self.filepath.stat().st_size
                    )
        except yaml.YAMLError:
            pass
        
        return None
    
    def _check_yaml_schema(self, content: str) -> Optional[DetectionResult]:
        """Check for YAML file that contains schema definitions"""
        try:
            data = yaml.safe_load(content)
            
            if isinstance(data, dict):
                # Check for schema-like patterns in YAML
                schema_indicators = [
                    'properties', 'type', 'definitions', 'required',
                    'schema', 'fields', 'items', '$ref'
                ]
                
                indicator_count = sum(1 for key in schema_indicators if key in data)
                
                # If it has multiple schema indicators, it's likely a schema
                if indicator_count >= 2:
                    metadata = {
                        'format': 'YAML Schema',
                        'indicators': [k for k in schema_indicators if k in data],
                        'root_keys': list(data.keys())[:5]
                    }
                    
                    return DetectionResult(
                        is_messaging_format=True,
                        standard=MessagingStandard.YAML,
                        content_type=ContentType.SCHEMA,
                        metadata=metadata,
                        filepath=str(self.filepath),
                        filename=self.filepath.name,
                        file_size=self.filepath.stat().st_size
                    )
        except yaml.YAMLError:
            pass
        
        return None
    
    def _check_kafka_connect(self, content: str) -> Optional[DetectionResult]:
        """Check for Kafka Connect format (schema + payload)"""
        data = self._parse_json_with_comments(content)
        
        if data and isinstance(data, dict) and 'schema' in data and 'payload' in data:
            metadata = {
                'format': 'Kafka Connect',
                'schema_present': True,
                'payload_present': True
            }
            
            # Extract schema info
            schema = data['schema']
            if isinstance(schema, dict):
                metadata['schema_type'] = schema.get('type', 'unknown')
                metadata['schema_name'] = schema.get('name', '')
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.KAFKA_CONNECT,
                content_type=ContentType.SCHEMA_DATA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None
    
    def _check_proto_definition(self, content: str) -> Optional[DetectionResult]:
        """Check for Protocol Buffer definition (.proto)"""
        
        # Quick check: .proto extension
        if self.filepath.suffix.lower() == '.proto':
            metadata = self._extract_proto_metadata(content)
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.PROTOBUF,
                content_type=ContentType.SCHEMA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        # Content-based check (more strict)
        lines = content.strip().split('\n')[:50]
        
        has_syntax = False
        has_message = False
        has_service = False
        package_name = None
        
        for line in lines:
            line = line.strip()
            if line.startswith('//') or line.startswith('#'):
                continue
            
            if line.startswith('syntax'):
                has_syntax = True
            elif line.startswith('message '):
                has_message = True
            elif line.startswith('service '):
                has_service = True
            elif line.startswith('package '):
                package_name = line.replace('package ', '').replace(';', '').strip()
        
        # Must have syntax and at least one message or service
        if has_syntax and (has_message or has_service):
            metadata = {
                'has_syntax': has_syntax,
                'has_message': has_message,
                'has_service': has_service
            }
            if package_name:
                metadata['package'] = package_name
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.PROTOBUF,
                content_type=ContentType.SCHEMA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None
    
    def _extract_proto_metadata(self, content: str) -> Dict[str, Any]:
        """Extract metadata from proto definition"""
        metadata = {}
        lines = content.strip().split('\n')[:50]
        
        for line in lines:
            line = line.strip()
            if line.startswith('syntax'):
                metadata['syntax'] = line.split('"')[1] if '"' in line else 'unknown'
            elif line.startswith('package '):
                metadata['package'] = line.replace('package ', '').replace(';', '').strip()
        
        # Count messages and services
        message_count = sum(1 for line in lines if line.strip().startswith('message '))
        service_count = sum(1 for line in lines if line.strip().startswith('service '))
        
        metadata['message_count'] = message_count
        metadata['service_count'] = service_count
        
        return metadata
    
    def _check_thrift_definition(self, content: str) -> Optional[DetectionResult]:
        """Check for Apache Thrift definition (.thrift)"""
        
        # Quick check: .thrift extension
        if self.filepath.suffix.lower() == '.thrift':
            metadata = self._extract_thrift_metadata(content)
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.THRIFT,
                content_type=ContentType.SCHEMA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        # Content-based check
        lines = content.strip().split('\n')[:50]
        
        has_namespace = False
        has_struct = False
        has_service = False
        
        for line in lines:
            line = line.strip()
            if line.startswith('//') or line.startswith('#'):
                continue
            
            if line.startswith('namespace '):
                has_namespace = True
            elif line.startswith('struct '):
                has_struct = True
            elif line.startswith('service '):
                has_service = True
        
        if (has_namespace or has_struct or has_service):
            metadata = self._extract_thrift_metadata(content)
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.THRIFT,
                content_type=ContentType.SCHEMA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None
    
    def _extract_thrift_metadata(self, content: str) -> Dict[str, Any]:
        """Extract metadata from Thrift definition"""
        metadata = {}
        lines = content.strip().split('\n')[:50]
        
        for line in lines:
            line = line.strip()
            if line.startswith('namespace '):
                parts = line.split()
                if len(parts) >= 3:
                    metadata['namespace'] = parts[2]
        
        # Count structs and services
        struct_count = sum(1 for line in lines if line.strip().startswith('struct '))
        service_count = sum(1 for line in lines if line.strip().startswith('service '))
        
        metadata['struct_count'] = struct_count
        metadata['service_count'] = service_count
        metadata['format'] = 'Apache Thrift IDL'
        
        return metadata
    
    def _check_json_data(self, content: str) -> Optional[DetectionResult]:
        """Check for general JSON data (not a specific schema format)"""
        data = self._parse_json_with_comments(content)
        
        if data:
            # Determine if it's likely messaging-related data
            metadata = {
                'format': 'JSON',
                'standard': 'RFC 8259 / ECMA-404',
                'root_type': type(data).__name__
            }
            
            if isinstance(data, dict):
                # Common messaging field patterns
                messaging_fields = [
                    'message', 'event', 'payload', 'data', 'body',
                    'timestamp', 'eventType', 'messageId', 'topic',
                    'key', 'value', 'headers', 'metadata'
                ]
                
                matching_fields = [f for f in messaging_fields if f in data]
                
                if matching_fields:
                    metadata['messaging_fields'] = matching_fields
                    metadata['likely_use'] = 'Message/Event data'
                else:
                    metadata['likely_use'] = 'General data'
                
                metadata['keys_count'] = len(data.keys())
                metadata['top_keys'] = list(data.keys())[:5]
            
            elif isinstance(data, list):
                metadata['items_count'] = len(data)
                metadata['likely_use'] = 'Message batch/array'
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.JSON,
                content_type=ContentType.DATA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None
    
    def _check_yaml_data(self, content: str) -> Optional[DetectionResult]:
        """Check for general YAML data"""
        try:
            data = yaml.safe_load(content)
            
            if data is not None:
                metadata = {
                    'format': 'YAML',
                    'root_type': type(data).__name__
                }
                
                if isinstance(data, dict):
                    # Common messaging field patterns
                    messaging_fields = [
                        'message', 'event', 'payload', 'data', 'body',
                        'timestamp', 'eventType', 'messageId', 'topic',
                        'key', 'value', 'headers', 'metadata'
                    ]
                    
                    matching_fields = [f for f in messaging_fields if f in data]
                    
                    if matching_fields:
                        metadata['messaging_fields'] = matching_fields
                        metadata['likely_use'] = 'Message/Event data'
                    else:
                        metadata['likely_use'] = 'Configuration/Data'
                    
                    metadata['keys_count'] = len(data.keys())
                    metadata['top_keys'] = list(data.keys())[:5]
                
                elif isinstance(data, list):
                    metadata['items_count'] = len(data)
                    metadata['likely_use'] = 'Message batch/array'
                
                return DetectionResult(
                    is_messaging_format=True,
                    standard=MessagingStandard.YAML,
                    content_type=ContentType.DATA,
                    metadata=metadata,
                    filepath=str(self.filepath),
                    filename=self.filepath.name,
                    file_size=self.filepath.stat().st_size
                )
        except yaml.YAMLError:
            pass
        
        return None
    
    def _check_avro_binary(self, raw_content: bytes) -> Optional[DetectionResult]:
        """Check for Avro Object Container Format"""
        # Avro binary files start with 'Obj' followed by version byte (0x01)
        if len(raw_content) >= 4 and raw_content[:3] == b'Obj' and raw_content[3] == 0x01:
            metadata = {
                'format': 'Avro Object Container File',
                'magic_bytes': 'Obj\\x01',
                'note': 'Contains embedded schema and data'
            }
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.AVRO,
                content_type=ContentType.SCHEMA_DATA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None
    
    def _check_protobuf_binary(self, raw_content: bytes) -> Optional[DetectionResult]:
        """Check for Protocol Buffer binary format - very conservative"""
        
        # Size constraints
        if len(raw_content) < 10 or len(raw_content) > 50000:
            return None
        
        # Check if it looks like text (exclude false positives)
        try:
            printable_count = sum(1 for byte in raw_content[:100] if 32 <= byte <= 126 or byte in [9, 10, 13])
            if printable_count > 80:
                return None
        except:
            pass
        
        # Protobuf detection with confidence scoring
        confidence_score = 0
        valid_tag_count = 0
        
        # Check first bytes for valid field tags
        for i in range(min(10, len(raw_content))):
            byte = raw_content[i]
            wire_type = byte & 0x07
            field_number = byte >> 3
            
            if wire_type in [0, 1, 2, 5] and 1 <= field_number <= 50:
                valid_tag_count += 1
                confidence_score += 1
        
        # Check for length-delimited fields (wire type 2)
        has_length_delimited = False
        for i in range(min(30, len(raw_content) - 1)):
            wire_type = raw_content[i] & 0x07
            if wire_type == 2:
                has_length_delimited = True
                if i + 1 < len(raw_content):
                    length = raw_content[i + 1]
                    if 0 < length < 128:
                        confidence_score += 2
        
        # High confidence threshold
        if confidence_score >= 6 and valid_tag_count >= 4 and has_length_delimited:
            metadata = {
                'format': 'Protocol Buffer binary',
                'confidence': 'high' if confidence_score >= 8 else 'medium',
                'note': 'Serialized protobuf message'
            }
            
            return DetectionResult(
                is_messaging_format=True,
                standard=MessagingStandard.PROTOBUF,
                content_type=ContentType.DATA,
                metadata=metadata,
                filepath=str(self.filepath),
                filename=self.filepath.name,
                file_size=self.filepath.stat().st_size
            )
        
        return None


def detect_messaging_file(filepath: str) -> DetectionResult:
    """
    Convenience function to detect messaging format files
    
    Args:
        filepath: Path to the file to analyze
        
    Returns:
        DetectionResult: Detailed detection results
    """
    detector = MessagingFileDetector(filepath)
    return detector.detect()


def print_detection_result(result: DetectionResult):
    """Pretty print detection results"""
    print(f"\n{'='*70}")
    print(f"Messaging File Detection Results")
    print(f"{'='*70}")
    print(f"File:              {result.filename}")
    print(f"Path:              {result.filepath}")
    print(f"Size:              {result.file_size:,} bytes")
    print(f"\nMessaging Format:  {'✓ YES' if result.is_messaging_format else '✗ NO'}")
    
    if result.is_messaging_format:
        print(f"Standard:          {result.standard.value}")
        print(f"Content Type:      {result.content_type.value.upper()}")
        
        if result.should_process():
            print(f"Should Process:    ✓ YES")
            processor = result.get_processor_hint()
            if processor:
                print(f"Suggested Handler: {processor}")
        else:
            print(f"Should Process:    ✗ NO")
        
        if result.metadata:
            print(f"\nMetadata:")
            for key, value in result.metadata.items():
                if value:  # Only show non-empty values
                    print(f"  {key:20s}: {value}")
    else:
        print(f"Note:              {result.metadata.get('note', 'Unknown format')}")
    
    print(f"{'='*70}\n")


def main():
    """Command line interface"""
    import sys
    
    if len(sys.argv) < 2:
        print("Messaging Format File Detector")
        print("=" * 70)
        print("\nUsage: python file_detector.py <filepath>")
        print("\nDetects messaging/streaming format files:")
        print("\n  Schema Formats:")
        print("    ✓ Apache Avro (.avsc)")
        print("    ✓ Protocol Buffers (.proto)")
        print("    ✓ Apache Thrift (.thrift)")
        print("    ✓ JSON Schema")
        print("    ✓ AsyncAPI")
        print("    ✓ OpenAPI/Swagger")
        print("    ✓ YAML schemas")
        print("\n  Data Formats:")
        print("    ✓ Avro binary (.avro) - schema+data")
        print("    ✓ Protocol Buffer binary - data")
        print("    ✓ JSON data")
        print("    ✓ YAML data")
        print("    ✓ Kafka Connect format - schema+data")
        print("\nDetermines:")
        print("  • Content type: SCHEMA, DATA, or SCHEMA+DATA")
        print("  • Which standard/spec the file follows")
        print("  • Suggested processor/handler for the file")
        print("\nExamples:")
        print("  python file_detector.py customer.avsc         # Avro schema")
        print("  python file_detector.py messages.avro         # Avro schema+data")
        print("  python file_detector.py user.proto            # Protobuf schema")
        print("  python file_detector.py schema.json           # JSON Schema")
        print("  python file_detector.py data.json             # JSON data")
        print("  python file_detector.py config.yaml           # YAML data")
        print("  python file_detector.py api.yaml              # OpenAPI/AsyncAPI")
        print("=" * 70)
        sys.exit(1)
    
    filepath = sys.argv[1]
    
    try:
        result = detect_messaging_file(filepath)
        print_detection_result(result)
        
        # Exit code based on whether it's a processable messaging format
        sys.exit(0 if result.should_process() else 1)
        
    except FileNotFoundError as e:
        print(f"\n✗ Error: {e}\n")
        sys.exit(2)
    except Exception as e:
        print(f"\n✗ Unexpected error: {e}\n")
        import traceback
        traceback.print_exc()
        sys.exit(3)


if __name__ == "__main__":
    main()
