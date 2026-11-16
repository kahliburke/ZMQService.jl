# Finding a server: a running server can write a small TOML file naming its endpoints, which a client
# reads to connect. The file is removed when the server closes; one whose process has gone is stale.

"""
    ServiceInfo

What a server's discovery file says: its `name`, request `endpoint`, broadcast `pub_endpoint`, the
`host` and process id `pid` it runs as, and the time it `started` (Unix seconds).
"""
Base.@kwdef struct ServiceInfo
    name::String = ""
    endpoint::String
    pub_endpoint::String = ""
    host::String = gethostname()
    pid::Int = 0
    started::Float64 = 0.0
end

"""
Whether process `pid` runs on this machine. Windows has no `kill -0`; there the process list is asked
(and a process that cannot be asked about counts as running, so a live server is never taken for gone).
"""
function process_alive(pid::Integer)
    pid > 0 || return false
    if Sys.iswindows()
        out = try read(`tasklist /FI "PID eq $pid" /NH`, String) catch; return true end
        return occursin(string(pid), out)
    end
    ccall(:kill, Cint, (Cint, Cint), pid, 0) == 0 || Libc.errno() == Libc.EPERM
end

# Written to a temporary file and moved into place, so a reader never sees half of one.
function write_discovery(path::AbstractString, info::ServiceInfo)
    mkpath(dirname(path))
    tmp = path * ".tmp"
    open(tmp, "w") do io
        TOML.print(io, Dict("name" => info.name, "endpoint" => info.endpoint, "pub_endpoint" => info.pub_endpoint,
                            "host" => info.host, "pid" => info.pid, "started" => info.started))
    end
    mv(tmp, path; force = true)
    nothing
end

"""
    discover(path) -> ServiceInfo or nothing

The server a discovery file at `path` names, or `nothing` when there is no file or its process, on
this machine, has gone (the stale file is removed). A server on another host is taken as named.
"""
function discover(path::AbstractString)
    isfile(path) || return nothing
    d = try
        TOML.parsefile(path)
    catch
        return nothing
    end
    haskey(d, "endpoint") || return nothing
    info = ServiceInfo(; name = get(d, "name", ""), endpoint = d["endpoint"], pub_endpoint = get(d, "pub_endpoint", ""),
                       host = get(d, "host", gethostname()), pid = get(d, "pid", 0), started = Float64(get(d, "started", 0.0)))
    if info.host == gethostname() && !process_alive(info.pid)
        rm(path; force = true)
        return nothing
    end
    info
end
