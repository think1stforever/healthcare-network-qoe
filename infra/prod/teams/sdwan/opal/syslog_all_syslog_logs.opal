extract_regex body,
  /^<(?P<prival>\d+)>\s*/
  /(?P<syslog_timestamp>[A-Z][a-z]{2} \d+ \d+:\d+:\d+)\s*/
  /(?<hostname>\S+)\s+/
  /(?P<unparsed>.*)/
extract_regex unparsed,
  /^Original\s*Address\s*=\s*(?P<original_addr>\S+)\s+/
  /(?P<message1>.*)/
extract_regex unparsed,
  /^(?<process2>\S+)(\[(?<pid2>\d+)\]\]?):\s+/
  /(?P<message2>.*)/
extract_regex unparsed,
  /^(?<process3>\S+)(\[(?<pid3>\d+))\s+/
  /(?P<message3>.*)/
extract_regex unparsed,
  /^(?<process4>[^\s\[]+):\s+/
  /(?P<message4>.*)/  



make_col
   facility_int: int_div(int64(prival),8)
  ,severity_int: mod(int64(prival),8)
  ,process:coalesce(process2,process3,process4)
  ,pid:coalesce(pid2,pid3)
  ,message:coalesce(message1,message2,message3,message4)

make_col failed_parse: 
     not is_null(message1) and not is_null(message2)
  or not is_null(message1) and not is_null(message3)
  or not is_null(message2) and not is_null(message3)
  or not is_null(message1) and not is_null(message4)
  or not is_null(message2) and not is_null(message4)
  or not is_null(message3) and not is_null(message4)
  or is_null(message)

make_col
   facility: case(
      facility_int = 0, "kernel"
     ,facility_int = 1, "user"
     ,facility_int = 2, "mail"
     ,facility_int = 3, "system"
     ,facility_int = 4, "sec/auth"
     ,facility_int = 5, "syslogd"
     ,facility_int = 6, "printer"
     ,facility_int = 7, "network"
     ,facility_int = 8, "UUCP"
     ,facility_int = 9, "clock"
     ,facility_int = 10, "sec/auth priv"
     ,facility_int = 11, "FTP"
     ,facility_int = 12, "NTP"
     ,facility_int = 13, "log audit"
     ,facility_int = 14, "log alert"
     ,facility_int = 15, "clock prop"
     ,facility_int = 16, "local0"
     ,facility_int = 17, "local1"
     ,facility_int = 18, "local2"
     ,facility_int = 19, "local3"
     ,facility_int = 20, "local4"
     ,facility_int = 21, "local5"
     ,facility_int = 22, "local6"
     ,facility_int = 23, "local7"
     ,true, "unknown"
   )
  ,severity: case(
      severity_int = 0, "Emergency"
     ,severity_int = 1, "Alert"
     ,severity_int = 2, "Critical"
     ,severity_int = 3, "Error"
     ,severity_int = 4, "Warning"
     ,severity_int = 5, "Notice"
     ,severity_int = 6, "Informational"
     ,severity_int = 7, "Debug"
     ,true, "Unknown"
  )

pick_col
    timestamp
   ,severity
   ,facility
   ,hostname
   ,process
   ,pid
   ,message
   ,syslog_timestamp
   ,attributes
   ,resource_attributes
   ,failed_parse
   ,body

interface "log", log:message
