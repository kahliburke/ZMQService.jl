# Finding a server: a running server can write a small TOML file naming its endpoints, which a client
# reads to connect. The file is removed when the server closes; one whose process has gone is stale.

"""
    ServiceInfo

What a server's discovery file says: its `name`, request `endpoint`, broadcast `pub_endpoint`,
process id `pid` and the time it `started` (Unix seconds).
"""
Base.@kwdef struct ServiceInfo
    name::String = ""
    endpoint::String
    pub_endpoint::String = ""
    pid::Int = 0
    started::Float64 = 0.0
end

"Whether process `pid` is running on this machine."
function process_alive(pid::Integer)
    pid > 0 || return false
    Sys.iswindows() && return true
    ccall(:kill, Cint, (Cint, Cint), pid, 0) == 0 || Libc.errno() == Libc.EPERM
end

function write_discovery(path::AbstractString, info::ServiceInfo)
    mkpath(dirname(path))
    tmp = path * ".tmp"
    open(tmp, "w") do io
        TOML.print(io, Dict("name" => info.name, "endpoint" => info.endpoint, "pub_endpoint" => info.pub_endpoint,
                            "pid" => info.pid, "started" => info.started))
    end
    mv(tmp, path; force = true)
    nothing
end

"""
    discover(path) -> ServiceInfo or nothing

The server a discovery file at `path` names, or `nothing` when there is no file or its process has
gone (a stale file is removed).
"""
function discover(path::AbstractString)
    isfile(path) || return nothing
    d = try
        TOML.parsefile(path)
    catch
        return nothing
    end
    info = ServiceInfo(; name = get(d, "name", ""), endpoint = d["endpoint"], pub_endpoint = get(d, "pub_endpoint", ""),
                       pid = get(d, "pid", 0), started = Float64(get(d, "started", 0.0)))
    if !process_alive(info.pid)
        rm(path; force = true)
        return nothing
    end
    info
end
