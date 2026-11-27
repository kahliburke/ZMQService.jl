"""
    ZMQService

A request service and a broadcast over ZeroMQ, between Julia processes.

A [`Server`](@ref) takes requests on a ROUTER socket, runs each through its handler and answers it,
serving one client's requests in the order they were sent and different clients' at once. It
publishes on an XPUB socket under topics, and tells its owner as subscribers come and go, so a topic
can be computed only while someone wants it, and a newcomer can be sent the state it missed.

A [`Client`](@ref) calls the server and subscribes to its topics. It keeps a heartbeat, knows whether
the server is there, and reconnects (with its subscriptions) when the server comes back.

Each server and client has its own ZMQ context and owns its sockets from one task each; nothing here
is global. Values cross as Julia `Serialization`, or as raw bytes with [`publish_bytes`](@ref). A TCP
endpoint is encrypted and authenticated with CURVE ([`ServerCurve`](@ref), [`ClientCurve`](@ref)).

The socket handling is KaimonGate's and KaimonSlate's, with the lessons they were learned from kept
beside the code (see sockets.jl).
"""
module ZMQService

using ZMQ
using Serialization
using FileWatching
using TOML

export Server, Client, ServiceInfo, ServerCurve, ClientCurve
export publish, publish_bytes, subscribers, subscribed, on_subscribe, on_unsubscribe
export call, call_raw, send!, subscribe, unsubscribe, connected, wait_connected, on_connect, on_disconnect, connect_to
export discover, curve_keypair, curve_public, RemoteError, CallTimeout, NotConnected, Incompatible

include("sockets.jl")
include("wire.jl")
include("curve.jl")
include("discovery.jl")
include("server.jl")
include("client.jl")

end
