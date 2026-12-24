filter edgeName ~ "SITE002" or edgeName ~ "SITE003"
timechart 10m, aboveBaseline:min(Critical - value), group_by(edgeName,hub)
