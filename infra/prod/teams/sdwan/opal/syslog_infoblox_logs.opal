filter starts_with(message, "infoblox-responses:")

extract_regex message,
  /^infoblox-responses:\s*/
  /(?P<infoblox_timestamp>\d{2}-[A-Z][a-z]{2}-\d{4} \d{2}:\d{2}:\d{2}.\d+)\s*/
  /client (?P<client_ip>[\d\.]+)#(?P<client_port>\d+):\s*/
  /(view (?P<view>\d+):\s*)?/
  /(?P<transport>\w+):\s*/
  /query: (?P<query>.*)/
  /response: (?P<response>.*)/

make_col view:if(view="",string_null(),view)

pick_col
   timestamp
  ,hostname
  ,client_ip
  ,client_port
  ,view
  ,transport
  ,query
  ,response
  ,attributes
  ,resource_attributes
  ,body
