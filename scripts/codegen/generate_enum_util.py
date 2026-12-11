import io
import os
import re

from python_helpers import codegen_args, write_if_changed

args = codegen_args("Generate EnumUtil's string conversions for the enums of DuckDB's sources")
DUCKDB_DIRS = [
    "catalog",
    "common",
    "execution",
    "formats",
    "function",
    "logging",
    "main",
    "optimizer",
    "original",
    "parallel",
    "parser",
    "planner",
    "storage",
    "transaction",
]

# Dont generate serialization for these enums
blacklist = [
    "CMExpressionType",
    "Layout",
    "MacroFunctionKind",
    "RegexOptions",
    "Flags",
    "Family",
    "Level",
    "Unit",
    "ContainerType",
    "Type",
    "CutCommit",
    "ComplexJSONType",
    "UnavailableReason",
    "VirtualColumnBindingType",
    "Slot",
    "State",
    "Mode",
    "ScheduleMode",
    "MemoryUpdateMode",
    "SchedulePolicy",
    "BatchDrainMode",
    "AccountedWriteAdoption",
    "FileWritePublicationState",
    "IdleFilter",
    "CreateDirectoryMode",
    "MatchRecognizeScope",
    "RemoveDirectoryMode",
    "FileExistence",
    "CopyOutputOwnership",
    "CopyOutputPublicationState",
    "PendingTaskCountMode",
    "PartitionKeyTrackerState",
    "ClaimState",
    "MoveBufferResult",
    "AppendAdmission",
    "AppendReservationState",
    "BufferedPushState",
    "CTEPipelineSelectionState",
    "ConsumerLifecycle",
    "ConsumerMode",
    "ConsumerReadState",
    "DataflowDependencyMode",
    "ExchangeLogEvent",
    "ExternalInputEventState",
    "MetaPipelineDependencyMode",
    "PipelineBroadcastExchangeCompletionMode",
    "PipelineBroadcastExchangeDirectPushState",
    "PipelineBroadcastExchangeLocalMode",
    "PipelineDependencyType",
    "PipelineInputChunkMode",
    "PendingBatchAdvanceState",
    "PipelineExternalInputCost",
    "PipelineExternalInputSupport",
    "PipelineSourceConsumption",
    "ProducerState",
    "ProjectionMode",
    "ReaderWakeMode",
    "RecursiveDependencyMode",
    "ReservationKind",
    "RowGroupBatchType",
    "RuntimeFilterCastMode",
    "SkippedTo",
    "SourceFinishNotificationState",
    "WatermarkState",
    "WriterWakeMode",
    # Internal to the Variant binary encoding; ParquetVariantNode::Kind is a nested enum,
    # which this script would emit unqualified.
    "Kind",
    "ParquetGroupKind",
    "VariantBasicType",
    "VariantPrimitiveType",
    "SyncState",
    "FoldResult",
    "SchedulerClass",
    "FrozenDatabases",
    "ExternalFileCachePrefetch",
    "MappedFileAccess",
    "ReadAheadSteps",
    "JSONValueType",
    "JSONReadFlags",
    "JSONWriteFlags",
    "TextEncoding",
    "Utf8DecodeStatus",
    "BlockCodec",
    "RawPredicateKind",
    "Denial",
]

enum_util_header_file = os.path.join(args.out, "iresearch", "common", "enum_util.hpp")
enum_util_source_file = os.path.join(args.out, "iresearch", "common", "enum_util.cpp")

# Overrides conversions for the following enums:
overrides = {
    "LogicalTypeId": {
        "SQLNULL": "NULL",
        "TIMESTAMP_TZ": "TIMESTAMP WITH TIME ZONE",
        "TIME_TZ": "TIME WITH TIME ZONE",
        "TIMESTAMP_SEC": "TIMESTAMP_S",
        "TIMESTAMP_TZ_NS": "TIMESTAMPTZ_NS",
    },
    "JoinType": {"OUTER": "FULL"},
    "Utf8Validation": {"STRICT_UTF8": "STRICT", "REPLACE_UTF8": "REPLACE", "IGNORE_UTF8": "IGNORE"},
    "OrderType": {
        "ORDER_DEFAULT": ["ORDER_DEFAULT", "DEFAULT"],
        "DESCENDING": ["DESCENDING", "DESC"],
        "ASCENDING": ["ASCENDING", "ASC"],
    },
    "OrderByNullType": {
        "ORDER_DEFAULT": ["ORDER_DEFAULT", "DEFAULT"],
        "NULLS_FIRST": ["NULLS FIRST", "NULLS_FIRST"],
        "NULLS_LAST": ["NULLS LAST", "NULLS_LAST"],
    },
    "CheckpointAbort": {
        "NO_ABORT": "NONE",
        "DEBUG_ABORT_BEFORE_TRUNCATE": "BEFORE_TRUNCATE",
        "DEBUG_ABORT_BEFORE_HEADER": "BEFORE_HEADER",
        "DEBUG_ABORT_AFTER_FREE_LIST_WRITE": "AFTER_FREE_LIST_WRITE",
        "DEBUG_ABORT_BEFORE_WAL_FINISH": "BEFORE_WAL_FINISH",
        "DEBUG_ABORT_BEFORE_MOVING_RECOVERY": "BEFORE_MOVING_RECOVERY",
        "DEBUG_ABORT_BEFORE_DELETING_CHECKPOINT_WAL": "BEFORE_DELETING_CHECKPOINT_WAL",
        "DEBUG_ABORT_BEFORE_HEADER_NON_FATAL": "BEFORE_HEADER_NON_FATAL",
        "DEBUG_ABORT_IN_MEMORY_CHECKPOINT": "IN_MEMORY_CHECKPOINT",
        "DEBUG_ABORT_BEFORE_WAL_FLUSH": "BEFORE_WAL_FLUSH",
    },
    "SampleMethod": {"SYSTEM_SAMPLE": "System", "BERNOULLI_SAMPLE": "Bernoulli", "RESERVOIR_SAMPLE": "Reservoir"},
    "TableReferenceType": {"EMPTY_FROM": "EMPTY"},
    "LogLevel": {
        "LOG_TRACE": "TRACE",
        "LOG_DEBUG": "DEBUG",
        "LOG_INFO": "INFO",
        "LOG_WARNING": "WARNING",
        "LOG_ERROR": "ERROR",
        "LOG_FATAL": "FATAL",
    },
    "RequestType": {
        "GET_REQUEST": "GET",
        "PUT_REQUEST": "PUT",
        "HEAD_REQUEST": "HEAD",
        "DELETE_REQUEST": "DELETE",
        "POST_REQUEST": "POST",
        "OPTIONS_REQUEST": "OPTIONS",
        "PATCH_REQUEST": "PATCH",
    },
    "CompressionType": {
        "COMPRESSION_AUTO": "AUTO",
        "COMPRESSION_UNCOMPRESSED": "UNCOMPRESSED",
        "COMPRESSION_CONSTANT": "CONSTANT",
        "COMPRESSION_RLE": "RLE",
        "COMPRESSION_DICTIONARY": "DICTIONARY",
        "COMPRESSION_PFOR_DELTA": "PFOR",
        "COMPRESSION_BITPACKING": "BITPACKING",
        "COMPRESSION_FSST": "FSST",
        "COMPRESSION_CHIMP": "CHIMP",
        "COMPRESSION_PATAS": "PATAS",
        "COMPRESSION_ALP": "ALP",
        "COMPRESSION_ALPRD": "ALPRD",
        "COMPRESSION_ZSTD": "ZSTD",
        "COMPRESSION_ROARING": "ROARING",
        "COMPRESSION_EMPTY": "EMPTY",
        "COMPRESSION_DICT_FSST": "DICT_FSST",
        "COMPRESSION_DICT_LZ4": "DICT_LZ4",
        "COMPRESSION_DICT_ZSTD": "DICT_ZSTD",
        "COMPRESSION_LZ4": "LZ4",
        "COMPRESSION_DICT_ZXC": "DICT_ZXC",
        "COMPRESSION_ZXC": "ZXC",
        "COMPRESSION_COL_DICT_FSST_PLUS": "DICT_FSST_PLUS",
        "COMPRESSION_COL_FSST_PLUS": "FSST_PLUS",
        "COMPRESSION_COL_DICT_ONPAIR": "DICT_ONPAIR",
        "COMPRESSION_COL_ONPAIR": "ONPAIR",
        "COMPRESSION_COL_DICT_FSST12": "DICT_FSST12",
        "COMPRESSION_COL_FSST12": "FSST12",
        "COMPRESSION_COL_DELTA": "DELTA",
        "COMPRESSION_COL_DICT": "DICT",
        "COMPRESSION_COL_DELTA_LZ4": "DELTA_LZ4",
        "COMPRESSION_COL_RLE_LZ4": "RLE_LZ4",
        "COMPRESSION_COL_DELTA_ZSTD": "DELTA_ZSTD",
        "COMPRESSION_COL_RLE_ZSTD": "RLE_ZSTD",
        "COMPRESSION_BEST_SPEED": "BEST_SPEED",
        "COMPRESSION_BEST_SIZE": "BEST_SIZE",
    },
    "ArrowFormatVersion": {"V1_0": "1.0", "V1_1": "1.1", "V1_2": "1.2", "V1_3": "1.3", "V1_4": "1.4", "V1_5": "1.5"},
    "TriggerTiming": {"BEFORE": "BEFORE", "AFTER": "AFTER", "INSTEAD_OF": "INSTEAD OF"},
    "TriggerEventType": {"INSERT_EVENT": "INSERT", "DELETE_EVENT": "DELETE", "UPDATE_EVENT": "UPDATE"},
    "TriggerForEach": {"STATEMENT": "STATEMENT", "ROW": "ROW"},
    "TransactionIsolationLevel": {
        "READ_UNCOMMITTED": "read uncommitted",
        "READ_COMMITTED": "read committed",
        "REPEATABLE_READ": "repeatable read",
        "SERIALIZABLE": "serializable",
    },
}

# get all the headers
hpp_files = []
for directory in DUCKDB_DIRS:
    for root, dirs, files in os.walk(os.path.join(args.root, "iresearch", directory)):
        dirs[:] = [d for d in dirs if os.path.join(root, d) != os.path.join(args.root, "iresearch", "storage", "versions")]
        for file in files:
            # Dont include the generated header itself recursively
            if file == "enum_util.hpp":
                continue

            if file.endswith(".hpp"):
                hpp_files.append(os.path.join(root, file))


def duckdb_header(path):
    with open(path, "r") as f:
        return "namespace duckdb" in f.read()


hpp_files = [path for path in hpp_files if duckdb_header(path)]


sentinels = {
    "CompressionType": ["ENUM_SIZE", "COMPRESSION_SERENEDB_COUNT"],
}


def remove_prefix(str, prefix):
    if str.startswith(prefix):
        return str[len(prefix) :]
    return str


# get all the enum classes
enums = []
enum_paths = []
enum_path_set = set()

for hpp_file in hpp_files:
    with open(hpp_file, "r") as f:
        text = f.read()
        for res in re.finditer(r"enum class (\w*)\s*:\s*(\w*)\s*{((?:\s*[^}])*)}", text, re.MULTILINE):
            file_path = os.path.relpath(hpp_file, args.root)
            enum_name = res.group(1)

            if enum_name in blacklist:
                continue

            enum_type = res.group(2)

            enum_members = []
            # Capture All members: \w+(\s*\=\s*-?\w*)?
            # group one is the member name
            # group two is the member value
            # First clean group from comments
            s = res.group(3)
            s = re.sub(r"\/\/.*", "", s)
            s = re.sub(r"\/\*.*\*\/", "", s)

            enum_values = {}
            for member in re.finditer(r"(\w+)(\s*\=\s*-?\w*)?", s):
                key = member.group(1)
                if key in sentinels.get(enum_name, ()):
                    continue
                strings = [key]
                if enum_name in overrides and key in overrides[enum_name]:
                    override = overrides[enum_name][key]
                    strings = override if isinstance(override, list) else [override]

                if member.group(2):
                    # If the member has a value, make sure it isnt already covered by another member
                    # If it is, we cant do anything else than ignore it
                    value = remove_prefix(member.group(2).strip(), "=").strip()
                    if value not in enum_values and value not in dict(enum_members):
                        enum_members.append((key, strings))
                else:
                    enum_members.append((key, strings))

            if not file_path in enum_path_set:
                enum_path_set.add(file_path)
                enum_paths.append(file_path)

            enums.append((enum_name, enum_type, enum_members))

enum_paths.sort()
enums.sort(key=lambda x: x[0])

header = """//-------------------------------------------------------------------------
// This file is automatically generated by scripts/generate_enum_util.py
// Do not edit this file manually, your changes will be overwritten
// If you want to exclude an enum from serialization, add it to the blacklist in the script
//
// Note: The generated code will only work properly if the enum is a top level item in the duckdb namespace
// If the enum is nested in a class, or in another namespace, the generated code will not compile.
// You should move the enum to the duckdb namespace, manually write a specialization or add it to the blacklist
//-------------------------------------------------------------------------\n\n
"""

# Write the enum util header
with io.StringIO() as f:
    f.write(header)

    f.write('#pragma once\n\n')
    f.write('#include <stdint.h>\n')
    f.write('#include <string_view>\n')
    f.write('#include "iresearch/common/string.hpp"\n\n')

    f.write("namespace duckdb {\n\n")

    f.write(
        """struct EnumUtil {
    // String -> Enum
    template <class T>
    static T FromString(std::string_view value) = delete;

    // Enum -> String
    template <class T>
    static const char *ToChars(T value) = delete;

    template <class T>
    static string ToString(T value) { return string(ToChars<T>(value)); }
};\n\n"""
    )

    # Forward declare all enums
    for enum_name, enum_type, _ in enums:
        f.write(f"enum class {enum_name} : {enum_type};\n\n")
    f.write("\n")

    # Forward declare all enum serialization functions
    for enum_name, enum_type, _ in enums:
        f.write(f"template<>\nconst char* EnumUtil::ToChars<{enum_name}>({enum_name} value);\n\n")
    f.write("\n")

    # Forward declare all enum dserialization functions
    for enum_name, enum_type, _ in enums:
        f.write(f"template<>\n{enum_name} EnumUtil::FromString<{enum_name}>(std::string_view value);\n\n")
    f.write("\n")

    f.write("}\n")
    write_if_changed(enum_util_header_file, f.getvalue())


with io.StringIO() as f:
    f.write(header)

    f.write('#include "iresearch/common/enum_util.hpp"\n')

    # Write the includes
    for enum_path in enum_paths:
        f.write(f'#include "{enum_path}"\n')
    f.write("\n")

    f.write("namespace duckdb {\n\n")

    for enum_name, enum_type, enum_members in enums:
        enum_string_array = "Get" + enum_name + "Values()"
        # Write the enum from string
        f.write(f"const StringUtil::EnumStringLiteral *{enum_string_array} {{\n")
        f.write(f"\tstatic constexpr StringUtil::EnumStringLiteral values[] {{\n")
        member_count = 0
        for key, strings in enum_members:
            for str_val in strings:
                if member_count != 0:
                    f.write(",\n")
                f.write(f"\t\t{{ static_cast<uint32_t>({enum_name}::{key}), \"{str_val}\" }}")
                member_count += 1
        f.write("\n\t};")
        f.write("\n\treturn values;")
        f.write("\n}\n\n")
        # An enum whose last member is ENUM_SIZE counts itself: the sentinel is not one of the values,
        # and appending a member no longer changes the generated count.
        last_member = enum_members[-1][0] if enum_members else ""
        if last_member == "ENUM_SIZE":
            member_count = f"static_cast<uint32_t>({enum_name}::{last_member})"
        f.write(f"template<>\nconst char* EnumUtil::ToChars<{enum_name}>({enum_name} value) {{\n")
        f.write(
            f"\treturn StringUtil::EnumToString({enum_string_array}, {member_count}, \"{enum_name}\", static_cast<uint32_t>(value));\n"
        )
        f.write("}\n\n")

        # Write the string to enum
        f.write(f"template<>\n{enum_name} EnumUtil::FromString<{enum_name}>(std::string_view value) {{\n")
        f.write(
            f"\treturn static_cast<{enum_name}>(StringUtil::StringToEnum({enum_string_array}, {member_count}, \"{enum_name}\", value));"
        )
        f.write("\n}\n\n")

    f.write("}\n\n")
    write_if_changed(enum_util_source_file, f.getvalue())
