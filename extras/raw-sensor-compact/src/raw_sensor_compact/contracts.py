"""Immutable producer-derived v1 schemas and strict projection compilation."""

# Field-map literals intentionally keep compact producer-derived arrays together.
# ruff: noqa: E501

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from .config import CompactionError


# Catalog field groups are expanded into explicit ordered arrays at import time;
# runtime projection never infers an output schema from a selected hour.
def _fields(groups: str) -> dict[str, str]:
    """Parse compact review-friendly ``TYPE:name,name;...`` catalog entries."""
    result: dict[str, str] = {}
    for group in groups.split(";"):
        if not group:
            continue
        dtype, names = group.split(":", 1)
        for name in names.split(","):
            if name in result:
                raise RuntimeError(f"Duplicate catalog field {name}")
            result[name] = dtype
    return result


_H = "VARCHAR:MessageType,Hostname,ActivityType,AgentId,Arch,Domain,DomainRole,OS,OSVersion,WintapVersion,ETLVersion,Collectors,RuntimeCapabilitiesJson;INTEGER:PID,ProcessorCount;BIGINT:EventTime,ReceiveTime,ProcessorSpeed,LastBoot;BOOLEAN:HasBattery"
_D = "VARCHAR:PidHash,ProcessName,MessageType,ActivityType,ComputerName,AgentId,ActivityId,CorrelationId;INTEGER:PID;BIGINT:EventTime"
_SX = "VARCHAR:MessageType,PidHash,ProcessName,AgentId,Hostname;INTEGER:PID,EventCount,PolicyEpoch;BIGINT:FirstSeen,LastSeen,EventTime"


_CATALOG: dict[str, dict[str, str]] = {
    "pidstat": _fields(
        "TIMESTAMP:time;INTEGER:uid,pid,cpu_core,iodelay_ticks;BIGINT:vsz_kb,rss_kb,pid_ns_inode;FLOAT:usr_percent,system_percent,guest_percent,wait_percent,cpu_percent,minflt_per_sec,majflt_per_sec,mem_percent,kb_read_per_sec,kb_write_per_sec,kb_cancelled_write_per_sec,context_switch_per_sec,nonvoluntary_context_switch_per_sec;VARCHAR:command,hostname,cgroup_path,container_runtime,container_id"
    ),
    "raw_process": _fields(
        "VARCHAR:ActivityType,AgentId,Hostname,MessageType,ObservationClockDomain,ObservationRunId,ParentPidHash,PidHash,ProcessName;INTEGER:PID;BIGINT:EventTime,ObservationTimeFileTimeUtc,ObservationTimeMonotonicNanoseconds,ReceiveTime;VARCHAR:CommandLine,CommandLineCaptureStatus,CommandLineSource,ExecutablePathSource,ExecutionObservationKind,FileMd5,FileSha2,ProcessPath,ProcessStartSource,UniqueProcessKey,UserName;INTEGER:ParentPid;BIGINT:StartTime;VARCHAR:ExitCodeCaptureStatus;INTEGER:CPUUtilization,HardFaultCount,TokenElevationType;BIGINT:CPUCycleCount,CommitCharge,CommitPeak,ExitCode,ReadOperationCount,ReadTransferKiloBytes,WriteOperationCount,WriteTransferKiloBytes"
    ),
    "raw_process_conn_incr": _fields(
        "VARCHAR:ActivityType,AgentId,ConnId,DestinationIpAddressString,Hostname,IncrType,IpEvent,LocalIpPrivateGateway,MessageType,PidHash,ProcessName,Protocol,RemoteIpPrivateGateway,SourceIpAddressString;INTEGER:DestinationPort,EventCount,InitialSeq,LocalPort,PID,PacketSize,RemotePort,SourcePort;BIGINT:EventTime,FirstSeenMs,LastSeenMs,LocalIpAddr,MaxPacketSize,MinPacketSize,PacketSizeSquared,ReceiveTime,RemoteIpAddr"
    ),
    "raw_process_file": _fields(
        "VARCHAR:ActivityType,ProcessName,AgentId,PidHash,Hostname,File_Path,File_Hash,MessageType;INTEGER:BytesRequested,EventCount,PID;BIGINT:FirstSeen,LastSeen,EventTime"
    ),
    "raw_host": _fields(_H),
    "raw_macip": _fields(
        "VARCHAR:MessageType,Hostname,ActivityType,Hash,PrivateGateway,Mac,Interface,Status,Flags,AgentId;INTEGER:PID,MTU;BIGINT:EventTime,ReceiveTime,IpAddr"
    ),
    "raw_focuschange": _fields(
        "VARCHAR:ProcessName,PidHash,Hostname,MessageType,AgentId;INTEGER:SessionId,DisplayTimeMS,OldProcessId,PID;BIGINT:EventTime"
    ),
    "raw_process_registry": _fields(
        "VARCHAR:AgentId,ActivityType,ProcessName,Reg_Data,Reg_DataType,Reg_PreviousData,Reg_PreviousDataType,PidHash,HostHame,Reg_Path,Reg_Value,Reg_Id_Hash,MessageType;INTEGER:EventCount,PID;BIGINT:FirstSeenMs,LastSeenMs;TIMESTAMP:EventTime"
    ),
    "raw_apicall": _fields(
        _D
        + ";VARCHAR:ProviderName,TargetProcessName,LinkSourceName,LinkTargetName,DesiredAccessString;INTEGER:TargetPid,ThreadId;UINTEGER:DesiredAccess,ReturnCode,TargetThreatId;BIGINT:NotifyRoutineAddress"
    ),
    "raw_cputrigger": _fields(
        _D
        + ";VARCHAR:EventName,UserName,AppName,AppPath,AppDescription;TIMESTAMP:Timestamp;INTEGER:AppCpuPercentage,TotalCpuPercentage,TotalCpuPercentageAllCores,TotalCpuPercentageOneCore,AppCpuPercentageOneCore;BOOLEAN:OnBatteryPower,UserBusy"
    ),
    "raw_eventlogevent": _fields(
        _D + ";VARCHAR:LogName,LogSource,EventMessage;INTEGER:EventId"
    ),
    "raw_imageload": _fields(
        _D
        + ";VARCHAR:FileName,DefaultBase,ImageBase,MD5;BIGINT:BuildTime;INTEGER:ImageChecksum,ImageSize"
    ),
    "raw_sessionchange": _fields(_D + ";VARCHAR:UserName,Description"),
    "raw_wmi": _fields(
        _D
        + ";INTEGER:ClientProcessId,CreatedProcessId,OperationId,ResultCode;VARCHAR:CommandLine,Operation,User;BOOLEAN:IsLocal"
    ),
    "raw_windowsshell": _fields(_D + ";VARCHAR:CommandText;INTEGER:SessionId"),
    "raw_powershell": _fields(
        _D
        + ";VARCHAR:ProviderGuid,ScriptBlockText,ScriptBlockId,Path;INTEGER:EventId,Version,ThreadId,MessageNumber,MessageTotal"
    ),
    "raw_thread": _fields(
        _D
        + ";INTEGER:SourcePid,TargetPid,TargetParentPid,SourceParentPid;VARCHAR:SourceName,TargetName"
    ),
    "raw_genericmessage": _fields(
        _D
        + ";VARCHAR:ProviderId,ProviderName,EventName,Payload;INTEGER:TargetProcessId"
    ),
    "raw_grouppolicy": _fields(_D + ";VARCHAR:FormattedMessage"),
    "raw_memorymap": _fields(
        _D
        + ";VARCHAR:Description,BaseAddress,AllocationBaseAddress,AllocationProtect,PageProtect,PageType;BIGINT:RegionSize;BOOLEAN:MZHeaderPresent"
    ),
    "raw_sysdig": _fields(
        _D
        + ";INTEGER:evt_cpu,evt_num,thread_tid;BIGINT:evt_outputtime;VARCHAR:evt_dir,evt_info,evt_type,proc_name"
    ),
    "raw_wintapalert": _fields(_D + ";VARCHAR:AlertName,AlertDescription"),
    "raw_selinuxavc": _fields(
        _SX
        + ";VARCHAR:SContext,TContext,TClass,RequestedPerms,DeniedPerms;BIGINT:RequestedMask,DeniedMask,AuditedMask;INTEGER:Result;BOOLEAN:Enforcing"
    ),
    "raw_selinuxtransition": _fields(
        _SX + ";BIGINT:OldSid,NewSid;VARCHAR:OldContext,NewContext,ExeFile"
    ),
    "raw_selinuxinteraction": _fields(
        _SX
        + ";BIGINT:SSid,TSid,RequestedMask;VARCHAR:SContext,TContext,TClass,Permission;BOOLEAN:Novel"
    ),
    "raw_smoke_test": _fields(
        "INTEGER:schema_version,manifest_version,revision,exit_code;VARCHAR:run_id,test_name,hostname,host_id,boot_id,phase,outcome,manifest_json,manifest_sha256;TIMESTAMPTZ:started_at_utc,completed_at_utc,published_at_utc;BOOLEAN:stimulus_only"
    ),
}

PARTITIONS: dict[str, tuple[str, ...]] = {
    name: (
        ("dayPK", "hourPK", "protoPK")
        if name == "raw_process_conn_incr"
        else ("dayPK", "hourPK")
    )
    for name in _CATALOG
}


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True


@dataclass(frozen=True)
class FamilyContract:
    name: str
    columns: tuple[Column, ...]


CONTRACT_ID = "raw-sensor-compaction-v1"
FAMILIES: dict[str, FamilyContract] = {
    family: FamilyContract(
        family,
        tuple(
            [Column(name, dtype) for name, dtype in sorted(fields.items())]
            + [Column(name, "VARCHAR") for name in PARTITIONS[family]]
        ),
    )
    for family, fields in sorted(_CATALOG.items())
}

_digest_payload = {
    "contract_id": CONTRACT_ID,
    "families": [
        {
            "name": name,
            "columns": [
                [column.name, column.type, column.nullable]
                for column in contract.columns
            ],
        }
        for name, contract in FAMILIES.items()
    ],
}
CONTRACT_DIGEST = hashlib.sha256(
    json.dumps(_digest_payload, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
).hexdigest()

_SIGNED = {"TINYINT": 0, "SMALLINT": 1, "INTEGER": 2, "BIGINT": 3, "HUGEINT": 4}


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def source_type_compatible(actual: str, expected: str) -> bool:
    aliases = {
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
    }
    actual = aliases.get(actual, actual)
    if actual == expected:
        return True
    return (
        actual in _SIGNED
        and expected in _SIGNED
        and _SIGNED[actual] <= _SIGNED[expected]
    )


def projection_sql(
    family: str,
    source_columns: list[tuple[str, str]],
    *,
    day: str,
    hour: str,
    protocol: str | None = None,
) -> str:
    """Validate an input footer and compile one ordered, fixed-shape projection."""
    contract = FAMILIES.get(family)
    if contract is None:
        raise CompactionError(f"Unsupported event family: {family}")
    expected = {column.name: column.type for column in contract.columns}
    seen: dict[str, str] = {}
    folded: set[str] = set()
    for name, dtype in source_columns:
        if name.casefold() in folded:
            raise CompactionError("Duplicate or case-colliding input columns")
        folded.add(name.casefold())
        if name not in expected:
            raise CompactionError(f"Unknown input column: {name}")
        if name in {"dayPK", "hourPK", "protoPK"} and dtype != "VARCHAR":
            raise CompactionError("Physical partition fields must be VARCHAR")
        if not source_type_compatible(dtype, expected[name]):
            raise CompactionError(
                f"Incompatible input type for {name}: {dtype} vs {expected[name]}"
            )
        seen[name] = dtype

    values = {"dayPK": day, "hourPK": hour, "protoPK": protocol}
    projections = []
    for column in contract.columns:
        name = column.name
        if name in values and name in seen:
            # Derived partition provenance is checked against a present payload column.
            # The caller runs the SQL validation before using this projection.
            projections.append(
                f"CAST({quote_identifier(name)} AS VARCHAR) AS {quote_identifier(name)}"
            )
        elif name in values:
            value = values[name]
            if value is None:
                raise CompactionError(
                    "Network input requires a recognized protocol partition"
                )
            literal = "'" + value.replace("'", "''") + "'"
            projections.append(
                f"CAST({literal} AS VARCHAR) AS {quote_identifier(name)}"
            )
        elif name in seen:
            projections.append(
                f"CAST({quote_identifier(name)} AS {column.type}) AS {quote_identifier(name)}"
            )
        else:
            projections.append(
                f"CAST(NULL AS {column.type}) AS {quote_identifier(name)}"
            )
    projection = ", ".join(projections)
    # DuckDB infers a fully populated expression as REQUIRED. Retain an explicit
    # nullable branch so Parquet encodes the contract's OPTIONAL fields physically.
    selected_row = ", ".join(
        f"CASE WHEN __contract_projected.{quote_identifier(column.name)} IS NULL "
        f"THEN CAST(NULL AS {column.type}) "
        f"ELSE __contract_projected.{quote_identifier(column.name)} END "
        f"AS {quote_identifier(column.name)}"
        for column in contract.columns
    )
    return (
        f"SELECT {selected_row} FROM (SELECT {projection} "
        "FROM read_parquet(?, hive_partitioning=false)) __contract_projected"
    )


def catalog_summary() -> dict:
    return {
        "contract_id": CONTRACT_ID,
        "digest": CONTRACT_DIGEST,
        "families": {
            name: len(contract.columns) for name, contract in FAMILIES.items()
        },
    }
