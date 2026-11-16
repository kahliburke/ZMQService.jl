# The server: requests on a ROUTER, broadcasts on an XPUB, each socket owned by a task of its own.

"""
    Server(handler; name = "service", dir = nothing, endpoint = nothing, pub_endpoint = nothing,
           spawn = f -> Threads.@spawn(f()), heartbeat = 1.0, pub_hwm = 10_000)

Serve `handler(request) -> reply` to clients, and broadcast to them with [`publish`](@ref).

Endpoints: with `dir`, the server binds IPC sockets there named after `name` and writes a discovery
file `dir/name.toml` for clients to find it by ([`discover`](@ref)); `endpoint` and `pub_endpoint`
bind elsewhere instead (`"tcp://127.0.0.1:0"` takes any free port), and are still written to the
file when `dir` is given. A second server will not start over a file whose process is alive.

One client's requests are served one at a time in the order it sent them; different clients' run at
once. `spawn(f)` starts the task that serves a client's waiting requests (it must not wait for `f`).
A handler's error is sent back, and thrown at the caller as a [`RemoteError`](@ref).

`heartbeat` is the interval in seconds of the ZMTP heartbeat on both sockets, which notices a client
gone without closing. `pub_hwm` bounds the messages queued to a slow subscriber; past it its
messages are dropped rather than held.
"""
mutable struct Server
    name::String
    endpoint::String
    pub_endpoint::String
    discovery::String
    started::Float64
    handler::Any
    spawn::Any
    ctx::ZMQ.Context
    running::Threads.Atomic{Bool}
    # replies for the ROUTER's owner to send: (client identity, corr, status, payload)
    replies::Channel{Tuple{Vector{UInt8},Vector{UInt8},UInt8,Vector{UInt8}}}
    # messages for the XPUB's owner to send
    pubq::Channel{Vector{Vector{UInt8}}}
    # each client with a request being served: the requests it sent since, in order
    lanes::Dict{Vector{UInt8},Vector{Tuple{UInt64,Any}}}
    lanes_lock::ReentrantLock
    # subscriptions: prefix => how many subscribers hold it
    subs::Dict{String,Int}
    subs_lock::ReentrantLock
    on_subscribe::Vector{Any}
    on_unsubscribe::Vector{Any}
    rwake::Union{Wake,Nothing}
    pwake::Union{Wake,Nothing}
    rtask::Union{Task,Nothing}
    ptask::Union{Task,Nothing}
end

function Server(handler; name::AbstractString = "service", dir = nothing, endpoint = nothing, pub_endpoint = nothing,
                spawn = f -> Threads.@spawn(f()), heartbeat::Real = 1.0, pub_hwm::Integer = 10_000)
    dir === nothing && (endpoint === nothing || pub_endpoint === nothing) &&
        throw(ArgumentError("give a directory to serve in, or both endpoints"))
    disc = ""
    if dir !== nothing
        mkpath(dir)
        disc = joinpath(dir, name * ".toml")
        other = discover(disc)
        other === nothing || error("$name is already served by process $(other.pid) (see $disc)")
    end
    ep = something(endpoint, dir === nothing ? nothing : ipc_endpoint(joinpath(dir, name * ".req")))
    pep = something(pub_endpoint, dir === nothing ? nothing : ipc_endpoint(joinpath(dir, name * ".pub")))
    ctx = ZMQ.Context()
    router = xpub = nothing
    try
        router = new_socket(ctx, ZMQ.ROUTER)
        router.linger = 0
        heartbeat!(router, heartbeat)
        bind(router, ep)
        ep = bound_endpoint(router)
        xpub = new_socket(ctx, ZMQ.XPUB)
        xpub.linger = 0
        xpub.sndhwm = pub_hwm
        setopt!(xpub, ZMQ_XPUB_VERBOSER, 1)   # every subscribe and unsubscribe, not only a topic's first and last
        heartbeat!(xpub, heartbeat)
        bind(xpub, pep)
        pep = bound_endpoint(xpub)
    catch
        router === nothing || close(router)
        xpub === nothing || close(xpub)
        close(ctx)
        rethrow()
    end
    s = Server(String(name), ep, pep, disc, time(), handler, spawn, ctx, Threads.Atomic{Bool}(true),
               Channel{Tuple{Vector{UInt8},Vector{UInt8},UInt8,Vector{UInt8}}}(Inf), Channel{Vector{Vector{UInt8}}}(Inf),
               Dict{Vector{UInt8},Vector{Tuple{UInt64,Any}}}(), ReentrantLock(), Dict{String,Int}(), ReentrantLock(),
               Any[], Any[], nothing, nothing, nothing, nothing)
    s.rtask = Threads.@spawn router_loop(s, router)
    s.ptask = Threads.@spawn pub_loop(s, xpub)
    isempty(disc) || write_discovery(disc, ServiceInfo(s))
    s
end

ServiceInfo(s::Server) = ServiceInfo(; s.name, s.endpoint, s.pub_endpoint, pid = getpid(), s.started)

Base.isopen(s::Server) = s.running[]
Base.show(io::IO, s::Server) = print(io, "Server(", repr(s.name), ", ", s.endpoint, ", ", s.pub_endpoint, isopen(s) ? "" : ", closed", ")")

# ── requests ──────────────────────────────────────────────────────────────────

function router_loop(s::Server, sock::ZMQ.Socket)
    w = Wake(sock)
    s.rwake = w
    try
        own!(() -> router_step!(s, sock, w), s.running, "the request loop of $(s.name)")
    finally
        close(w)
        close(sock)
    end
end

function router_step!(s::Server, sock::ZMQ.Socket, w::Wake)
    while isready(s.replies)
        id, corr, status, payload = take!(s.replies)
        try
            send_frames(sock, (id, corr, [status], payload))   # a client gone since is dropped by the ROUTER
        catch e
            interrupted(e) || s.running[] || return
            @debug "reply not sent" exception = e
        end
    end
    if readable(sock)
        frames = recv_frames(sock)
        length(frames) >= 3 && take_request!(s, frames[1], frames[2], frames[end])
    elseif !isready(s.replies)
        park!(w)
    end
end

function take_request!(s::Server, id::Vector{UInt8}, corrb::Vector{UInt8}, payload::Vector{UInt8})
    corr = corr_of(corrb)
    corr === nothing && return
    req = try
        decode(payload)
    catch e
        return reply!(s, id, corr, FAILED, "the request could not be read: " * sprint(showerror, e))
    end
    req isa Ping && return reply!(s, id, corr, OK, (name = s.name, pid = getpid(), started = s.started))
    start = lock(s.lanes_lock) do
        q = get(s.lanes, id, nothing)
        q === nothing || (push!(q, (corr, req)); return false)
        s.lanes[id] = Tuple{UInt64,Any}[]
        true
    end
    start || return nothing
    run = () -> serve_lane(s, id, corr, req)
    try
        s.spawn(run)
    catch e
        # a spawner that fails must not drop the request, nor leave the client's lane waiting on it
        @warn "ZMQService: the request spawner failed; serving on the default pool" server = s.name exception = e maxlog = 5
        Threads.@spawn run()
    end
    nothing
end

"Serve a client's requests, from `req` on through those it sent meanwhile, until none is left."
function serve_lane(s::Server, id::Vector{UInt8}, corr::UInt64, req)
    try
        while true
            status, value = try
                OK, Base.invokelatest(s.handler, req)
            catch e
                @debug "handler failed" server = s.name exception = (e, catch_backtrace())
                FAILED, sprint(showerror, e)
            end
            reply!(s, id, corr, status, value)
            next = lock(s.lanes_lock) do
                q = s.lanes[id]
                isempty(q) ? (delete!(s.lanes, id); nothing) : popfirst!(q)
            end
            next === nothing && return
            corr, req = next
        end
    catch e
        # given up rather than left registered, which would hold the client's later requests forever
        lock(() -> delete!(s.lanes, id), s.lanes_lock)
        s.running[] && @error "ZMQService: a client's requests stopped being served" server = s.name exception = (e, catch_backtrace())
    end
end

function reply!(s::Server, id::Vector{UInt8}, corr::UInt64, status::UInt8, value)
    corr == NO_REPLY && return nothing
    payload = try
        encode(value)
    catch e
        status = FAILED
        encode("the reply could not be serialized: " * sprint(showerror, e))
    end
    s.running[] || return nothing
    put!(s.replies, (id, corr_bytes(corr), status, payload))
    w = s.rwake
    w === nothing || wake!(w)
    nothing
end

# ── broadcasts ────────────────────────────────────────────────────────────────

function pub_loop(s::Server, sock::ZMQ.Socket)
    w = Wake(sock)
    s.pwake = w
    try
        own!(() -> pub_step!(s, sock, w), s.running, "the broadcast loop of $(s.name)")
    finally
        close(w)
        close(sock)
    end
end

function pub_step!(s::Server, sock::ZMQ.Socket, w::Wake)
    while isready(s.pubq)
        frames = take!(s.pubq)
        try
            send_frames(sock, frames)   # past a subscriber's high-water mark the XPUB drops, never waits
        catch e
            interrupted(e) || s.running[] || return
            @debug "broadcast not sent" exception = e
        end
    end
    if readable(sock)
        subscription!(s, recv_bytes(sock))
    elseif !isready(s.pubq)
        park!(w)
    end
end

# An XPUB subscription message: 0x01 then the prefix to subscribe to, or 0x00 then the one to drop.
function subscription!(s::Server, frame::Vector{UInt8})
    isempty(frame) && return
    on = frame[1] == 0x01
    topic = String(frame[2:end])
    last = lock(s.subs_lock) do
        n = get(s.subs, topic, 0)
        on && (s.subs[topic] = n + 1; return false)
        n <= 1 ? delete!(s.subs, topic) : (s.subs[topic] = n - 1)
        n == 1
    end
    on ? fire(s, s.on_subscribe, topic) : last && fire(s, s.on_unsubscribe, topic)
    nothing
end

function fire(s::Server, fs::Vector{Any}, topic::String)
    for f in lock(() -> copy(fs), s.subs_lock)
        try
            Base.invokelatest(f, topic)
        catch e
            @warn "ZMQService: a subscription callback failed" server = s.name topic exception = (e, catch_backtrace()) maxlog = 5
        end
    end
end

"""
    on_subscribe(f, s::Server)

Call `f(prefix)` each time a client subscribes to `prefix`, a second client to the same prefix
included, so `f` can publish what a newcomer missed. Runs on the task that owns the broadcast
socket: keep it short, or hand the work on.
"""
on_subscribe(f, s::Server) = (lock(() -> push!(s.on_subscribe, f), s.subs_lock); nothing)

"""
    on_unsubscribe(f, s::Server)

Call `f(prefix)` when the last client subscribed to `prefix` drops it (or goes). Runs on the task
that owns the broadcast socket.
"""
on_unsubscribe(f, s::Server) = (lock(() -> push!(s.on_unsubscribe, f), s.subs_lock); nothing)

"The prefixes clients are subscribed to, each with how many hold it."
subscribers(s::Server) = lock(() -> copy(s.subs), s.subs_lock)

"""
    subscribed(s::Server, topic) -> Bool

Whether any client would receive a broadcast on `topic`: whether it holds a subscription that
`topic` begins with.
"""
function subscribed(s::Server, topic::AbstractString)
    lock(s.subs_lock) do
        for p in keys(s.subs)
            startswith(topic, p) && return true
        end
        false
    end
end

"""
    publish(s::Server, topic, value)

Broadcast `value` (serialized) under `topic` to the clients subscribed to a prefix of it. Returns
at once; the broadcast socket's task sends it.
"""
publish(s::Server, topic::AbstractString, value) = enqueue_pub!(s, topic, VALUE, encode(value))

"""
    publish_bytes(s::Server, topic, bytes::Vector{UInt8})

Broadcast `bytes` as they are, with no serialization either side: a subscriber's callback gets the
`Vector{UInt8}`. `bytes` is sent from another task, so do not change it after.
"""
publish_bytes(s::Server, topic::AbstractString, bytes::Vector{UInt8}) = enqueue_pub!(s, topic, BYTES, bytes)

function enqueue_pub!(s::Server, topic, kind::UInt8, payload::Vector{UInt8})
    s.running[] || return nothing
    put!(s.pubq, Vector{UInt8}[Vector{UInt8}(codeunits(topic)), [kind], payload])
    w = s.pwake
    w === nothing || wake!(w)
    nothing
end

"""
    close(s::Server)

Stop serving: the sockets' tasks close them, and the discovery file goes. Requests being served
finish, but their replies are not sent.
"""
function Base.close(s::Server)
    Threads.atomic_xchg!(s.running, false) || return nothing
    for w in (s.rwake, s.pwake)
        w === nothing || wake!(w)
    end
    close_ctx(s.ctx, (s.rtask, s.ptask), s.name)
    if !isempty(s.discovery)
        info = discover(s.discovery)
        (info === nothing || info.pid == getpid()) && rm(s.discovery; force = true)
    end
    nothing
end
