-- Pipelined requests for wrk: DEPTH requests (default 16) in each write.
--   wrk -t4 -c64 -d10s -s benchmarks/pipeline.lua http://127.0.0.1:3012/
-- The requests per second wrk reports count every request of a write.
local depth = tonumber(os.getenv("DEPTH")) or 16

init = function(args)
  local requests = {}
  for i = 1, depth do
    requests[i] = wrk.format("GET", "/")
  end
  req = table.concat(requests)
end

request = function()
  return req
end
