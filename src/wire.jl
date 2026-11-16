# What crosses the wire.
#
#   request   client → server   [corr (8 bytes), serialize(request)]       (the ROUTER adds the client's identity)
#   reply     server → client   [corr, status (1 byte), payload]
#   broadcast server → clients  [topic, kind (1 byte), payload]
#
# A request whose corr is 0 wants no reply. A reply's status is OK (payload: the serialized value) or
# FAILED (payload: the serialized error text). A broadcast's kind is VALUE (serialized) or BYTES (raw).

const OK = 0x00
const FAILED = 0x01
const VALUE = 0x00
const BYTES = 0x01

"The corr of a request that wants no reply."
const NO_REPLY = UInt64(0)
"The corr the client's heartbeat uses."
const HEARTBEAT = typemax(UInt64)

corr_bytes(id::UInt64) = [(id >> (8 * (i - 1))) % UInt8 for i in 1:8]
function corr_of(b::AbstractVector{UInt8})
    length(b) == 8 || return nothing
    id = UInt64(0)
    for i in 1:8
        id |= UInt64(b[i]) << (8 * (i - 1))
    end
    id
end

"""
A request every server answers itself, on the task that reads requests rather than behind its
handlers: with its name, process id, when it started, and its Julia version (whose `Serialization`
the other side must read).
"""
struct Ping end

"The Julia versions whose serialized values read alike: the same major and minor release."
serial_version(v::VersionNumber = VERSION) = VersionNumber(v.major, v.minor)

function encode(x)
    io = IOBuffer()
    serialize(io, x)
    take!(io)
end
decode(b::AbstractVector{UInt8}) = deserialize(IOBuffer(b))

"An error the server's handler threw, carried back to the caller with its message."
struct RemoteError <: Exception
    msg::String
end
Base.showerror(io::IO, e::RemoteError) = print(io, "RemoteError: ", e.msg)

"No reply came in `secs` seconds."
struct CallTimeout <: Exception
    secs::Float64
end
Base.showerror(io::IO, e::CallTimeout) = print(io, "CallTimeout: no reply in $(e.secs) s")

"The request could not be sent: no server is connected at `endpoint`."
struct NotConnected <: Exception
    endpoint::String
end
Base.showerror(io::IO, e::NotConnected) = print(io, "NotConnected: no server at $(e.endpoint)")

"The server runs a Julia whose serialized values this one cannot be sure to read."
struct Incompatible <: Exception
    why::String
end
Base.showerror(io::IO, e::Incompatible) = print(io, "Incompatible: ", e.why)
