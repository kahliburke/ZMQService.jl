# CURVE: encryption and authentication for a TCP endpoint (from KaimonGate's gate_curve.jl). An IPC
# socket is guarded by its file's permissions, but a TCP port can be reached by every user of the
# machine (a loopback one) or the network, and a request is deserialized, which can run code. So a
# server on TCP takes a key, or is told plainly that it serves in the open.
#
# This is the mechanism only: keys, the server and client roles, and a ZAP handler that asks the
# server's owner whom to admit. Where keys are kept and which clients are trusted is the host's to
# decide.

"""
    curve_keypair() -> (public, secret)

A fresh CURVE keypair, each key 40 Z85 characters (libzmq is built with libsodium in ZeroMQ_jll).
"""
function curve_keypair()
    pub = Vector{UInt8}(undef, 41)   # 40 Z85 chars + NUL
    sec = Vector{UInt8}(undef, 41)
    ZMQ.lib.zmq_curve_keypair(pub, sec) == 0 || zmq_error("zmq_curve_keypair (is libzmq built with libsodium?)")
    GC.@preserve pub sec (unsafe_string(pointer(pub)), unsafe_string(pointer(sec)))
end

"The Z85 public key of Z85 secret key `secret`."
function curve_public(secret::AbstractString)
    sec = codeunits(String(secret))
    pub = Vector{UInt8}(undef, 41)
    GC.@preserve sec (ZMQ.lib.zmq_curve_public(pub, pointer(sec)) == 0 || zmq_error("zmq_curve_public"))
    GC.@preserve pub unsafe_string(pointer(pub))
end

"A 32-byte binary key (a client's, from a ZAP request) as its 40 Z85 characters."
function z85_encode(bin::AbstractVector{UInt8})
    length(bin) == 32 || error("CURVE: expected a 32-byte key, got $(length(bin))")
    dest = Vector{UInt8}(undef, 41)   # 32 * 5/4 + 1
    src = collect(UInt8, bin)
    GC.@preserve dest src (ZMQ.lib.zmq_z85_encode(dest, pointer(src), length(src)) == C_NULL && zmq_error("zmq_z85_encode"))
    GC.@preserve dest unsafe_string(pointer(dest))
end

"""
    ServerCurve(secret; allow = nothing)

A server's CURVE: its Z85 `secret` key, and `allow(client_public)`, asked at each client's handshake
what to make of it by its Z85 public key: `true` admits a trusted client, whose requests are
deserialized and served by the handler; a non-empty string admits a restricted client under that
name, whose requests are never deserialized and go as bytes to the server's `restricted` handler (see
[`Server`](@ref)); anything else refuses it. With no `allow`, any client that holds the server's public
key is admitted, trusted: the traffic is encrypted and the server authenticated, the clients not.
"""
struct ServerCurve
    secret::String
    allow::Any
end
ServerCurve(secret::AbstractString; allow = nothing) = ServerCurve(String(secret), allow)

"""
    ClientCurve(server; public, secret)

A client's CURVE: the server's Z85 public key `server`, and the client's own keypair (a fresh one by
default, which is enough unless the server admits clients by key).
"""
struct ClientCurve
    server::String
    public::String
    secret::String
end
function ClientCurve(server::AbstractString; public = nothing, secret = nothing)
    if public === nothing || secret === nothing
        public, secret = curve_keypair()
    end
    ClientCurve(String(server), String(public), String(secret))
end

"The domain a server's sockets authenticate in, which the ZAP handler serves."
const ZAP_DOMAIN = "zmqservice"
"Where libzmq looks for a context's ZAP handler."
const ZAP_ENDPOINT = "inproc://zeromq.zap.01"

"Make `sock` a CURVE server (before it binds), its clients admitted through ZAP when `c` has an `allow`."
function curve_server!(sock::ZMQ.Socket, c::ServerCurve)
    setopt!(sock, ZMQ_CURVE_SERVER, 1)
    setopt!(sock, ZMQ_CURVE_SECRETKEY, c.secret)
    if c.allow !== nothing
        setopt!(sock, ZMQ_ZAP_DOMAIN, ZAP_DOMAIN)
        setopt!(sock, ZMQ_ZAP_ENFORCE_DOMAIN, 1)          # a handshake the handler does not answer is refused, not admitted
    end
    nothing
end

"Make `sock` a CURVE client of the server `c` names (before it connects)."
function curve_client!(sock::ZMQ.Socket, c::ClientCurve)
    setopt!(sock, ZMQ_CURVE_SERVERKEY, c.server)
    setopt!(sock, ZMQ_CURVE_PUBLICKEY, c.public)
    setopt!(sock, ZMQ_CURVE_SECRETKEY, c.secret)
    nothing
end

"""
The ZAP handler's loop: each CURVE handshake on the server's context arrives here as a request, and is
answered 200 (admit) or 400 (refuse) by the server's `allow`, the user id it answers with marking a
restricted client's connection, which every message on it then carries. ZAP 1.0 request frames: version,
request id, domain, address, identity, mechanism, then the credentials (for CURVE, the client's 32 key
bytes). ZAP only gates new handshakes: a client refused later stays connected until it reconnects.
"""
function zap_loop(s, sock::ZMQ.Socket, allow)
    w = OwnerWake(sock)
    try
        while s.running[]
            if readable(sock)
                frames = recv_frames(sock)
                length(frames) >= 7 || continue
                a = try
                    Base.invokelatest(allow, z85_encode(frames[7]))
                catch e
                    @warn "ZMQService: the CURVE admission check failed; refusing" exception = e maxlog = 5
                    false
                end
                user = a === true ? "" : a isa AbstractString && !isempty(a) && isvalid(a) && !occursin(r"[\x00-\x1f]", a) ? String(a) : nothing
                send_frames(sock, ("1.0", frames[2], user === nothing ? "400" : "200", user === nothing ? "denied" : "OK",
                                   something(user, ""), ""))
            else
                park!(w)
            end
        end
        :stop
    finally
        close(w)
    end
end
