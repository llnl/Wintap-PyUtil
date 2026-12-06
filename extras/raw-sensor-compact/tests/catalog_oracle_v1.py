"""Independent test oracle transcribed from family-catalog-v1.md producer tables."""

# ruff: noqa: E501

# This deliberately duplicates the reviewed catalog as test data. Do not import
# the implementation's FAMILIES/_CATALOG here: drift must fail the comparison.
H = "S:MessageType,Hostname,ActivityType,AgentId,Arch,Domain,DomainRole,OS,OSVersion,WintapVersion,ETLVersion,Collectors,RuntimeCapabilitiesJson;I:PID,ProcessorCount;L:EventTime,ReceiveTime,ProcessorSpeed,LastBoot;B:HasBattery"
D = "S:PidHash,ProcessName,MessageType,ActivityType,ComputerName,AgentId,ActivityId,CorrelationId;I:PID;L:EventTime"
SX = "S:MessageType,PidHash,ProcessName,AgentId,Hostname;I:PID,EventCount,PolicyEpoch;L:FirstSeen,LastSeen,EventTime"

PAYLOAD = {
    "pidstat": "T:time;I:uid,pid,cpu_core,iodelay_ticks;L:vsz_kb,rss_kb,pid_ns_inode;F:usr_percent,system_percent,guest_percent,wait_percent,cpu_percent,minflt_per_sec,majflt_per_sec,mem_percent,kb_read_per_sec,kb_write_per_sec,kb_cancelled_write_per_sec,context_switch_per_sec,nonvoluntary_context_switch_per_sec;S:command,hostname,cgroup_path,container_runtime,container_id",
    "raw_process": "S:ActivityType,AgentId,Hostname,MessageType,ObservationClockDomain,ObservationRunId,ParentPidHash,PidHash,ProcessName,CommandLine,CommandLineCaptureStatus,CommandLineSource,ExecutablePathSource,ExecutionObservationKind,FileMd5,FileSha2,ProcessPath,ProcessStartSource,UniqueProcessKey,UserName,ExitCodeCaptureStatus;I:PID,ParentPid,CPUUtilization,HardFaultCount,TokenElevationType;L:EventTime,ObservationTimeFileTimeUtc,ObservationTimeMonotonicNanoseconds,ReceiveTime,StartTime,CPUCycleCount,CommitCharge,CommitPeak,ExitCode,ReadOperationCount,ReadTransferKiloBytes,WriteOperationCount,WriteTransferKiloBytes",
    "raw_process_conn_incr": "S:ActivityType,AgentId,ConnId,DestinationIpAddressString,Hostname,IncrType,IpEvent,LocalIpPrivateGateway,MessageType,PidHash,ProcessName,Protocol,RemoteIpPrivateGateway,SourceIpAddressString;I:DestinationPort,EventCount,InitialSeq,LocalPort,PID,PacketSize,RemotePort,SourcePort;L:EventTime,FirstSeenMs,LastSeenMs,LocalIpAddr,MaxPacketSize,MinPacketSize,PacketSizeSquared,ReceiveTime,RemoteIpAddr",
    "raw_process_file": "S:ActivityType,ProcessName,AgentId,PidHash,Hostname,File_Path,File_Hash,MessageType;I:BytesRequested,EventCount,PID;L:FirstSeen,LastSeen,EventTime",
    "raw_host": H,
    "raw_macip": "S:MessageType,Hostname,ActivityType,Hash,PrivateGateway,Mac,Interface,Status,Flags,AgentId;I:PID,MTU;L:EventTime,ReceiveTime,IpAddr",
    "raw_focuschange": "S:ProcessName,PidHash,Hostname,MessageType,AgentId;I:SessionId,DisplayTimeMS,OldProcessId,PID;L:EventTime",
    "raw_process_registry": "S:AgentId,ActivityType,ProcessName,Reg_Data,Reg_DataType,Reg_PreviousData,Reg_PreviousDataType,PidHash,HostHame,Reg_Path,Reg_Value,Reg_Id_Hash,MessageType;I:EventCount,PID;L:FirstSeenMs,LastSeenMs;T:EventTime",
    "raw_apicall": D
    + ";S:ProviderName,TargetProcessName,LinkSourceName,LinkTargetName,DesiredAccessString;I:TargetPid,ThreadId;U:DesiredAccess,ReturnCode,TargetThreatId;L:NotifyRoutineAddress",
    "raw_cputrigger": D
    + ";S:EventName,UserName,AppName,AppPath,AppDescription;T:Timestamp;I:AppCpuPercentage,TotalCpuPercentage,TotalCpuPercentageAllCores,TotalCpuPercentageOneCore,AppCpuPercentageOneCore;B:OnBatteryPower,UserBusy",
    "raw_eventlogevent": D + ";S:LogName,LogSource,EventMessage;I:EventId",
    "raw_imageload": D
    + ";S:FileName,DefaultBase,ImageBase,MD5;L:BuildTime;I:ImageChecksum,ImageSize",
    "raw_sessionchange": D + ";S:UserName,Description",
    "raw_wmi": D
    + ";I:ClientProcessId,CreatedProcessId,OperationId,ResultCode;S:CommandLine,Operation,User;B:IsLocal",
    "raw_windowsshell": D + ";S:CommandText;I:SessionId",
    "raw_powershell": D
    + ";S:ProviderGuid,ScriptBlockText,ScriptBlockId,Path;I:EventId,Version,ThreadId,MessageNumber,MessageTotal",
    "raw_thread": D
    + ";I:SourcePid,TargetPid,TargetParentPid,SourceParentPid;S:SourceName,TargetName",
    "raw_genericmessage": D
    + ";S:ProviderId,ProviderName,EventName,Payload;I:TargetProcessId",
    "raw_grouppolicy": D + ";S:FormattedMessage",
    "raw_memorymap": D
    + ";S:Description,BaseAddress,AllocationBaseAddress,AllocationProtect,PageProtect,PageType;L:RegionSize;B:MZHeaderPresent",
    "raw_sysdig": D
    + ";I:evt_cpu,evt_num,thread_tid;L:evt_outputtime;S:evt_dir,evt_info,evt_type,proc_name",
    "raw_wintapalert": D + ";S:AlertName,AlertDescription",
    "raw_selinuxavc": SX
    + ";S:SContext,TContext,TClass,RequestedPerms,DeniedPerms;L:RequestedMask,DeniedMask,AuditedMask;I:Result;B:Enforcing",
    "raw_selinuxtransition": SX + ";L:OldSid,NewSid;S:OldContext,NewContext,ExeFile",
    "raw_selinuxinteraction": SX
    + ";L:SSid,TSid,RequestedMask;S:SContext,TContext,TClass,Permission;B:Novel",
    "raw_smoke_test": "I:schema_version,manifest_version,revision,exit_code;S:run_id,test_name,hostname,host_id,boot_id,phase,outcome,manifest_json,manifest_sha256;TZ:started_at_utc,completed_at_utc,published_at_utc;B:stimulus_only",
}

TYPE = {
    "S": "VARCHAR",
    "I": "INTEGER",
    "L": "BIGINT",
    "U": "UINTEGER",
    "B": "BOOLEAN",
    "F": "FLOAT",
    "T": "TIMESTAMP",
    "TZ": "TIMESTAMPTZ",
}


def expected_schema(family: str) -> tuple[tuple[str, str, bool], ...]:
    fields = []
    for group in PAYLOAD[family].split(";"):
        code, names = group.split(":", 1)
        fields.extend((name, TYPE[code], True) for name in names.split(","))
    fields.sort(key=lambda field: field[0])
    fields.extend((name, "VARCHAR", True) for name in ("dayPK", "hourPK"))
    if family == "raw_process_conn_incr":
        fields.append(("protoPK", "VARCHAR", True))
    return tuple(fields)
