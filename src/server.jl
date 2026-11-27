# The server: requests on a ROUTER, broadcasts on an XPUB, each socket owned by a task of its own and
# run under `supervise` (see sockets.jl).

"""
    Server(handler; name = "service", dir = nothing, endpoint = nothing, pub_endpoint = nothing,
           spawn = f -> Threads.@spawn(f()), heartbeat = 1.0, pub_hwm = 10_000,
           max_message = 256 MiB, curve = nothing, insecure = false, restricted = nothing)

Serve `handler(request) -> reply` to clients, and broadcast to them with [`publish`](@ref).

Endpoints: with `dir`, the server binds IPC sockets there named after `name` (on Windows, which has
no IPC, loopback TCP ports) and writes a discovery file `dir/name.toml` for clients to find it by
([`discover`](@ref)); `endpoint` and `pub_endpoint` bind elsewhere instead (`"tcp://127.0.0.1:0"`
takes any free port), and are still written to the file when `dir` is given. A second server will
not start over a file whose process is alive. An IPC socket's file is readable by its owner only, and
bound again if it is removed while the server runs.

A TCP endpoint takes `curve`, a [`ServerCurve`](@ref): anyone who reaches an open one can have the
server deserialize what they send, which can run code. `insecure = true` serves one open anyway.

A client the curve's `allow` admits under a name is restricted: its requests are never deserialized.
`restricted(name, bytes) -> bytes` answers each, from the request's bytes, with the reply's bytes; a
restricted client calls with [`call_raw`](@ref). Without `restricted`, such a client's requests are
refused. Its heartbeat is answered as any client's.

One client's requests are served one at a time in the order it sent them; different clients' at once.
`spawn(f)` starts the task that serves a client's waiting requests (it must not wait for `f`). A
handler's error is sent back and thrown at the caller as a [`RemoteError`](@ref). A ping is answered
at once, whatever the handlers are doing.

`heartbeat` is the interval in seconds of the ZMTP heartbeat on both sockets, which notices a client
gone without closing. `pub_hwm` bounds the messages queued to a slow subscriber; past it its messages
are dropped rather than held. A message larger than `max_message` bytes is refused, its sender
dropped.
"""
mutable struct Server
    name::String
    endpoint::String
    pub_endpoint::String
    discovery::String
    started::Float64
    handler::Any
    restricted::Any                   # (name, bytes) -> bytes for a restricted client's requests, or nothing
    spawn::Any
    opts::NamedTuple                  # how its sockets are made: heartbeat, pub_hwm, max_message, curve
    ctx::ZMQ.Context
    running::Threads.Atomic{Bool}
    exiting::Bool                     # closed as the process exits: nothing waits, the context is left to the OS
    owners::Threads.Atomic{Int}       # owner tasks still running: the last one closes the context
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
    rwake::Union{OwnerWake,Nothing}
    pwake::Union{OwnerWake,Nothing}
    rtask::Union{Task,Nothing}
    ptask::Union{Task,Nothing}
    ztask::Union{Task,Nothing}
end

"The discovery files this process's servers hold now: a file naming this process but none of them is left over."
const SERVING = Set{String}()
const SERVING_LOCK = ReentrantLock()

function Server(handler; name::AbstractString = "service", dir = nothing, endpoint = nothing, pub_endpoint = nothing,
                spawn = f -> Threads.@spawn(f()), heartbeat::Real = 1.0, pub_hwm::Integer = 10_000,
                max_message::Integer = 256 * 2^20, curve::Union{Nothing,ServerCurve} = nothing, insecure::Bool = false,
                restricted = nothing)
    dir === nothing && (endpoint === nothing || pub_endpoint === nothing) &&
        throw(ArgumentError("give a directory to serve in, or both endpoints"))
    disc = ""
    if dir !== nothing
        mkpath(dir)
        disc = joinpath(dir, name * ".toml")
        other = discover(disc)
        # one this process wrote and no server of its own holds now (the process's state started afresh in
        # place, keeping its pid) is left over: taken over, not refused
        other !== nothing && other.pid == getpid() && !(abspath(disc) in lock(() -> copy(SERVING), SERVING_LOCK)) &&
            (rm(disc; force = true); other = nothing)
        other === nothing || error("$name is already served by process $(other.pid) (see $disc)")
    end
    loopback = Sys.iswindows() && dir !== nothing          # Windows has no ipc://: loopback TCP, as an IPC socket would be
    local_ep(ext) = loopback ? "tcp://127.0.0.1:0" : ipc_endpoint(joinpath(dir, name * ext))
    ep = endpoint === nothing ? local_ep(".req") : String(endpoint)
    pep = pub_endpoint === nothing ? local_ep(".pub") : String(pub_endpoint)
    open_tcp = curve === nothing && !insecure && !(loopback && endpoint === nothing && pub_endpoint === nothing) &&
               (ipc_path(ep) === nothing || ipc_path(pep) === nothing)
    open_tcp && throw(ArgumentError("a TCP endpoint lets whoever reaches it have requests deserialized, which can run code: " *
                                    "give `curve`, or `insecure = true` to serve it open"))
    opts = (heartbeat = Float64(heartbeat), pub_hwm = Int(pub_hwm), max_message = Int(max_message), curve = curve)
    ctx = ZMQ.Context()
    zap = router = xpub = nothing
    try
        if curve !== nothing && curve.allow !== nothing      # the ZAP handler binds before the sockets it authenticates
            zap = new_socket(ctx, ZMQ.REP); zap.linger = 0; bind(zap, ZAP_ENDPOINT)
        end
        router = bind_socket(ctx, ZMQ.ROUTER, ep, opts); ep = bound_endpoint(router)
        xpub = bind_socket(ctx, ZMQ.XPUB, pep, opts); pep = bound_endpoint(xpub)
    catch
        for k in (zap, router, xpub)
            k === nothing || try close(k) catch end
        end
        close(ctx)
        rethrow()
    end
    s = Server(String(name), ep, pep, disc, time(), handler, restricted, spawn, opts, ctx, Threads.Atomic{Bool}(true), false,
               Threads.Atomic{Int}(zap === nothing ? 2 : 3),
               Channel{Tuple{Vector{UInt8},Vector{UInt8},UInt8,Vector{UInt8}}}(Inf), Channel{Vector{Vector{UInt8}}}(Inf),
               Dict{Vector{UInt8},Vector{Tuple{UInt64,Any}}}(), ReentrantLock(), Dict{String,Int}(), ReentrantLock(),
               Any[], Any[], nothing, nothing, nothing, nothing, nothing)
    zap === nothing ||
        (s.ztask = spawn_owner(() -> run_owner(s, zap, k -> zap_loop(s, k, curve.allow), () -> rebind(s, ZMQ.REP, ZAP_ENDPOINT),
                                               "the CURVE handler of $name")))
    s.rtask = spawn_owner(() -> run_owner(s, router, k -> router_loop(s, k), () -> rebind(s, ZMQ.ROUTER, s.endpoint),
                                          "the request loop of $name"))
    s.ptask = spawn_owner(() -> run_owner(s, xpub, k -> pub_loop(s, k), () -> rebind(s, ZMQ.XPUB, s.pub_endpoint),
                                          "the broadcast loop of $name"))
    try
        isempty(disc) || (write_discovery(disc, ServiceInfo(s)); lock(() -> push!(SERVING, abspath(disc)), SERVING_LOCK))
    catch
        close(s)
        rethrow()
    end
    s
end

ServiceInfo(s::Server) = ServiceInfo(; s.name, s.endpoint, s.pub_endpoint, pid = getpid(), s.started)

Base.isopen(s::Server) = s.running[]
Base.show(io::IO, s::Server) = print(io, "Server(", repr(s.name), ", ", s.endpoint, ", ", s.pub_endpoint, isopen(s) ? "" : ", closed", ")")

"A ROUTER or XPUB made as the server's are, bound to `endpoint`, its IPC file readable by this user only."
function bind_socket(ctx::ZMQ.Context, typ, endpoint::AbstractString, opts)
    sock = new_socket(ctx, typ)
    try
        sock.linger = 0                                    # close() never waits on unsent messages
        heartbeat!(sock, opts.heartbeat)
        if typ == ZMQ.XPUB
            sock.sndhwm = opts.pub_hwm
            setopt!(sock, ZMQ_XPUB_VERBOSER, 1)            # every subscribe and unsubscribe, not only a topic's first and last
        else
            max_message!(sock, opts.max_message)
        end
        opts.curve === nothing || curve_server!(sock, opts.curve)
        bind(sock, endpoint)
        p = ipc_path(endpoint)
        p === nothing || chmod(p, 0o600)
    catch
        close(sock)
        rethrow()
    end
    sock
end

# A fresh socket in place of a dead one, on the same endpoint (its IPC file removed first, as a bind
# over a stale one needs). Subscriptions start over: the subscribers' SUBs reconnect and send theirs again.
function rebind(s::Server, typ, endpoint)
    if typ == ZMQ.REP
        k = new_socket(s.ctx, ZMQ.REP); k.linger = 0; bind(k, endpoint)
        return k
    end
    p = ipc_path(endpoint)
    p === nothing || rm(p; force = true)
    typ == ZMQ.XPUB && lock(() -> empty!(s.subs), s.subs_lock)
    bind_socket(s.ctx, typ, endpoint, s.opts)
end

"An owner task: `loop` on `sock` under `supervise`, then the socket closed, and the context once no owner is left."
function run_owner(s::Server, sock::ZMQ.Socket, loop, rebuild, what)
    try
        sock = supervise(loop, sock, rebuild, s.running, what)
    finally
        try close(sock) catch end
        Threads.atomic_sub!(s.owners, 1) == 1 && !s.exiting && try close(s.ctx) catch end
    end
end

"""
An IPC socket's file, looked at once a second while idle, bound again on the same socket if it is
gone: it was removed, and new peers could no longer connect. The socket is kept, so the peers
connected through it stay so. (A fresh socket in its place would not do: libzmq closes the old one on
its own thread, and unlinks its path as it does, which by then is the new socket's file.)
"""
function keep_file!(sock::ZMQ.Socket, endpoint::AbstractString, looked::Ref{Float64})
    path = ipc_path(endpoint)
    (path === nothing || time() - looked[] < 1.0) && return
    looked[] = time()
    ispath(path) && return
    @warn "ZMQService: a socket's file vanished; binding it again" path
    bind(sock, endpoint)
    chmod(path, 0o600)
    nothing
end

# ── requests ──────────────────────────────────────────────────────────────────

function router_loop(s::Server, sock::ZMQ.Socket)
    w = OwnerWake(sock)
    s.rwake = w
    looked = Ref(time())
    try
        while s.running[]
            send_replies!(s, sock)
            if readable(sock)
                frames, user = recv_frames_from(sock)
                length(frames) >= 3 || continue
                # who sent it is known before anything is decoded: a restricted client's bytes never are
                isempty(user) ? take_request!(s, frames[1], frames[2], frames[end]) :
                                take_restricted!(s, frames[1], frames[2], frames[end], user)
            elseif !isready(s.replies)
                keep_file!(sock, s.endpoint, looked)
                park!(w)
            end
        end
        s.exiting || send_replies!(s, sock; until = time() + 1.0)   # the last replies, a moment to go
        :stop
    finally
        s.rwake === w && (s.rwake = nothing)
        close(w)
    end
end

# A reply the ROUTER cannot route (its client gone) or whose client's queue is full is dropped there.
function send_replies!(s::Server, sock::ZMQ.Socket; until = Inf)
    while isready(s.replies) && time() < until
        id, corr, status, payload = take!(s.replies)
        send_frames(sock, (id, corr, [status], payload))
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
    req isa Ping && return reply!(s, id, corr, OK, (name = s.name, pid = getpid(), started = s.started, julia = string(VERSION)))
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

"A restricted client's request: its name and its bytes, never deserialized."
struct Restricted
    name::String
    bytes::Vector{UInt8}
end

function take_restricted!(s::Server, id::Vector{UInt8}, corrb::Vector{UInt8}, payload::Vector{UInt8}, name::String)
    corr = corr_of(corrb)
    corr === nothing && return
    # its heartbeat, answered by its corr: a client's heartbeat is a ping, here not read
    corr == HEARTBEAT && return reply!(s, id, corr, OK, (name = s.name, pid = getpid(), started = s.started, julia = string(VERSION)))
    req = Restricted(name, payload)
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
        @warn "ZMQService: the request spawner failed; serving on the default pool" server = s.name exception = e maxlog = 5
        Threads.@spawn run()
    end
    nothing
end

# A restricted client's request answered: the reply's bytes as they are, or a refusal's text as bytes.
function serve_restricted(s::Server, req::Restricted)
    s.restricted === nothing && return FAILED, Vector{UInt8}(codeunits("this service serves no restricted clients"))
    try
        r = Base.invokelatest(s.restricted, req.name, req.bytes)
        r isa AbstractVector{UInt8} ? (OK, Vector{UInt8}(r)) :
            r isa AbstractString ? (OK, Vector{UInt8}(codeunits(r))) : (FAILED, Vector{UInt8}(codeunits("the reply was not bytes")))
    catch e
        @debug "restricted handler failed" server = s.name exception = (e, catch_backtrace())
        FAILED, Vector{UInt8}(codeunits(sprint(showerror, e)))
    end
end

"Serve a client's requests, from `req` on through those it sent meanwhile, until none is left."
function serve_lane(s::Server, id::Vector{UInt8}, corr::UInt64, req)
    try
        while true
            if req isa Restricted
                status, bytes = serve_restricted(s, req)
                reply_bytes!(s, id, corr, status, bytes)
            else
                status, value = try
                    OK, Base.invokelatest(s.handler, req)
                catch e
                    @debug "handler failed" server = s.name exception = (e, catch_backtrace())
                    FAILED, sprint(showerror, e)
                end
                reply!(s, id, corr, status, value)
            end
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

function reply_bytes!(s::Server, id::Vector{UInt8}, corr::UInt64, status::UInt8, bytes::Vector{UInt8})
    (corr == NO_REPLY || !s.running[]) && return nothing
    put!(s.replies, (id, corr_bytes(corr), status, bytes))
    wake!(s.rwake)
    nothing
end

function reply!(s::Server, id::Vector{UInt8}, corr::UInt64, status::UInt8, value)
    corr == NO_REPLY && return nothing
    payload = try
        encode(value)
    catch e
        status = FAILED                                   # still a reply, or the caller waits out its deadline for nothing
        encode("the reply could not be serialized: " * sprint(showerror, e))
    end
    s.running[] || return nothing
    put!(s.replies, (id, corr_bytes(corr), status, payload))
    wake!(s.rwake)
    nothing
end

# ── broadcasts ────────────────────────────────────────────────────────────────

function pub_loop(s::Server, sock::ZMQ.Socket)
    w = OwnerWake(sock)
    s.pwake = w
    looked = Ref(time())
    try
        while s.running[]
            send_broadcasts!(s, sock)
            if readable(sock)
                subscription!(s, recv_bytes(sock))
            elseif !isready(s.pubq)
                keep_file!(sock, s.pub_endpoint, looked)
                park!(w)
            end
        end
        s.exiting || send_broadcasts!(s, sock; until = time() + 1.0)
        :stop
    finally
        s.pwake === w && (s.pwake = nothing)
        close(w)
    end
end

# Past a subscriber's high-water mark the XPUB drops its copy, never waits.
function send_broadcasts!(s::Server, sock::ZMQ.Socket; until = Inf)
    while isready(s.pubq) && time() < until
        send_frames(sock, take!(s.pubq))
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
    wake!(s.pwake)
    nothing
end

"""
    close(s::Server; exiting = false)

Stop serving: the replies and broadcasts queued are sent for up to a second, the sockets' tasks close
them and the context, and the discovery file goes. Requests still being served are not answered.

`exiting` is for a close as the process exits (from `atexit`, which runs inside libuv's own loop):
nothing waits then, and the context is left to the operating system.
"""
function Base.close(s::Server; exiting::Bool = false)
    Threads.atomic_xchg!(s.running, false) || return nothing
    s.exiting = exiting
    wake!(s.rwake); wake!(s.pwake)
    if !exiting
        for t in (s.rtask, s.ptask, s.ztask)
            wait_task(t, 3.0) || @warn "ZMQService: a socket's task has not finished; its context is left open" server = s.name
        end
    end
    if !isempty(s.discovery)
        lock(() -> delete!(SERVING, abspath(s.discovery)), SERVING_LOCK)
        info = discover(s.discovery)
        (info === nothing || info.pid == getpid()) && rm(s.discovery; force = true)
    end
    nothing
end
