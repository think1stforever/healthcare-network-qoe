filter contains(message,"Solarwinds")
make_col 
    edgename:upper(split_part(string(attributes['net.peer.name']), ".", 1))
    ,edgeip:ipv4(string(attributes['net.peer.ip']))

join on(edgeip=@EdgeDevices.edgeIP), logicalId:@EdgeDevices.logicalId

pick_col
    timestamp
   ,severity
   ,edgename
   ,edgeip
   ,message
   ,syslog_timestamp
   ,attributes
   ,resource_attributes
   ,body
   ,logicalId