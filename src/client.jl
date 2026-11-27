# The client: requests on a DEALER, broadcasts on a SUB, each socket owned by a task of its own and
# run under `supervise` (see sockets.jl).

"""
    Client(endpoint, pub_endpoint = ""; heartbeat = 1.0, down_after = 3heartbeat + 2, max_message = 256 MiB,
           curve = nothing)
    Client(info::ServiceInfo; discovery = "", kw...)
    connect_to(path; kw...)

A connection to a [`Server`](@ref): [`call`](@ref) it, [`send!`](@ref) it requests that want no
reply, and [`subscribe`](@ref) to its broadcasts (when there is a `pub_endpoint`). `connect_to` finds
the server by its discovery file, and finds it again there if it comes back on other endpoints.

The client pings the server every `heartbeat` seconds. It counts as [`connected`](@ref) from the first
answer until none has come for `down_after` seconds (more than a long GC pause), and [`on_connect`](@ref)
callbacks run each time it connects, including to a server that restarted, which is where a client
re-reads state it keeps. ZMQ reconnects by itself, and the subscriptions go with it. A server whose
Julia serializes differently (another minor release) is not connected to.

A request is only sent while the server is connected; otherwise `call` throws [`NotConnected`](@ref)
at once rather than leave it queued to arrive after the caller has gone on. A server on TCP with
CURVE takes `curve`, a [`ClientCurve`](@ref).
"""
mutable struct Client
    endpoint::String
    pub_endpoint::String
    discovery::String                 # its server's discovery file, read again while the server is gone ("" for none)
    heartbeat::Float64
    down_after::Float64
    opts::NamedTuple                  # how its sockets are made: max_message, curve
    ctx::ZMQ.Context
    running::Threads.Atomic{Bool}
    exiting::Bool
    owners::Threads.Atomic{Int}
    sendq::Channel{Tuple{UInt64,Vector{UInt8}}}
    pending::Dict{UInt64,Channel{Any}}
    pending_lock::ReentrantLock
    counter::Threads.Atomic{UInt64}
    # subscription changes for the SUB's owner: (subscribe?, prefix)
    subq::Channel{Tuple{Bool,String}}
    topics::Dict{String,Any}
    topics_lock::ReentrantLock
    up::Threads.Atomic{Bool}
    heard::Threads.Atomic{Float64}
    looked::Float64                   # when the discovery file was last read
    server::Any                       # the server's last answer to a ping: (name, pid, started, julia)
    incompatible::String              # why the server cannot be used ("" when it can)
    on_connect::Vector{Any}
    on_disconnect::Vector{Any}
    cb_lock::ReentrantLock
    dwake::Union{OwnerWake,Nothing}
    swake::Union{OwnerWake,Nothing}
    dtask::Union{Task,Nothing}
    stask::Union{Task,Nothing}
end

function Client(endpoint::AbstractString, pub_endpoint::AbstractString = ""; discovery::AbstractString = "",
                heartbeat::Real = 1.0, down_after::Real = 3heartbeat + 2.0, max_message::Integer = 256 * 2^20,
                curve::Union{Nothing,ClientCurve} = nothing)
    opts = (max_message = Int(max_message), curve = curve, heartbeat = Float64(heartbeat))
    ctx = ZMQ.Context()
    dealer = sub = nothing
    try
        dealer = dealer_socket(ctx, endpoint, opts)
        isempty(pub_endpoint) || (sub = sub_socket(ctx, pub_endpoint, opts, String[]))
    catch
        dealer === nothing || try close(dealer) catch end
        sub === nothing || try close(sub) catch end
        close(ctx)
        rethrow()
    end
    c = Client(String(endpoint), String(pub_endpoint), String(discovery), Float64(heartbeat), Float64(down_after), opts, ctx,
               Threads.Atomic{Bool}(true), false, Threads.Atomic{Int}(sub === nothing ? 1 : 2),
               Channel{Tuple{UInt64,Vector{UInt8}}}(Inf), Dict{UInt64,Channel{Any}}(), ReentrantLock(),
               Threads.Atomic{UInt64}(0), Channel{Tuple{Bool,String}}(Inf), Dict{String,Any}(), ReentrantLock(),
               Threads.Atomic{Bool}(false), Threads.Atomic{Float64}(0.0), time(), nothing, "", Any[], Any[], ReentrantLock(),
               nothing, nothing, nothing, nothing)
    c.dtask = spawn_owner(() -> run_owner(c, dealer, k -> dealer_loop(c, k), () -> rebuild_dealer(c), "the request loop of the client of $(c.endpoint)"))
    sub === nothing ||
        (c.stask = spawn_owner(() -> run_owner(c, sub, k -> sub_loop(c, k), () -> rebuild_sub(c), "the broadcast loop of the client of $(c.endpoint)")))
    c
end

Client(info::ServiceInfo; kw...) = Client(info.endpoint, info.pub_endpoint; kw...)

"""
    connect_to(path; kw...) -> Client

A client of the server the discovery file at `path` names (see [`discover`](@ref)), which looks there
again for the server's endpoints while it is gone. `kw` as [`Client`](@ref) takes them.
"""
function connect_to(path::AbstractString; kw...)
    info = discover(path)
    info === nothing && error("no server is running by $path")
    Client(info; discovery = path, kw...)
end

Base.isopen(c::Client) = c.running[]
Base.show(io::IO, c::Client) =
    print(io, "Client(", c.endpoint, isopen(c) ? (connected(c) ? ", connected" : ", not connected") : ", closed", ")")

function dealer_socket(ctx::ZMQ.Context, endpoint, opts)
    sock = new_socket(ctx, ZMQ.DEALER)
    try
        sock.linger = 0
        sock.sndhwm = 1000
        sock.immediate = true          # queue only to a connected server: a request never arrives late
        heartbeat!(sock, opts.heartbeat)
        max_message!(sock, opts.max_message)
        opts.curve === nothing || curve_client!(sock, opts.curve)
        connect(sock, endpoint)
    catch
        close(sock)
        rethrow()
    end
    sock
end

function sub_socket(ctx::ZMQ.Context, endpoint, opts, prefixes)
    sock = new_socket(ctx, ZMQ.SUB)
    try
        sock.linger = 0
        heartbeat!(sock, opts.heartbeat)
        max_message!(sock, opts.max_message)
        opts.curve === nothing || curve_client!(sock, opts.curve)
        for p in prefixes
            ZMQ.subscribe(sock, p)
        end
        connect(sock, endpoint)
    catch
        close(sock)
        rethrow()
    end
    sock
end

# A fresh DEALER: the replies the old one was waiting for will not come, so their callers are told now.
function rebuild_dealer(c::Client)
    fail_pending!(c)
    dealer_socket(c.ctx, c.endpoint, c.opts)
end
# A fresh SUB, holding the subscriptions the old one did.
rebuild_sub(c::Client) = sub_socket(c.ctx, c.pub_endpoint, c.opts, lock(() -> collect(keys(c.topics)), c.topics_lock))

"An owner task: `loop` on `sock` under `supervise`, then the socket closed, and the context once no owner is left."
function run_owner(c::Client, sock::ZMQ.Socket, loop, rebuild, what)
    try
        sock = supervise(loop, sock, rebuild, c.running, what)
    finally
        try close(sock) catch end
        if Threads.atomic_sub!(c.owners, 1) == 1
            fail_pending!(c)
            c.exiting || try close(c.ctx) catch end
        end
    end
end

function fail_pending!(c::Client)
    lock(c.pending_lock) do
        for inbox in values(c.pending)
            put!(inbox, NotConnected(c.endpoint))
        end
    end
end

# ── requests ──────────────────────────────────────────────────────────────────

const PING = encode(Ping())

function dealer_loop(c::Client, sock::ZMQ.Socket)
    w = OwnerWake(sock; tick = 0.1)
    c.dwake = w
    pinged = 0.0
    try
        while c.running[]
            t = time()
            if c.heartbeat > 0 && t - pinged >= (c.up[] ? c.heartbeat : 0.1)
                pinged = t
                send_frames(sock, (corr_bytes(HEARTBEAT), PING))
                c.up[] && t - c.heard[] > c.down_after && went_down!(c)
                !c.up[] && rediscover!(c) && return :rebind
            end
            while isready(c.sendq)
                corr, payload = take!(c.sendq)
                send_frames(sock, (corr_bytes(corr), payload)) || answer!(c, corr, NotConnected(c.endpoint))
            end
            if readable(sock)
                frames = recv_frames(sock)
                length(frames) >= 3 && take_reply!(c, frames[1], frames[2], frames[3])
            elseif !isready(c.sendq)
                park!(w)
            end
        end
        :stop
    finally
        c.dwake === w && (c.dwake = nothing)
        close(w)
    end
end

"""
While the server is gone, its discovery file read again (once a second): whether it now names other
endpoints, which the client takes. A server bound to `tcp://…:0` comes back on new ports.
"""
function rediscover!(c::Client)
    (isempty(c.discovery) || time() - c.looked < 1.0) && return false
    c.looked = time()
    info = discover(c.discovery)
    (info === nothing || (info.endpoint == c.endpoint && info.pub_endpoint == c.pub_endpoint)) && return false
    @info "ZMQService: the server moved; connecting to it there" endpoint = info.endpoint
    c.endpoint = info.endpoint; c.pub_endpoint = info.pub_endpoint
    true
end

function take_reply!(c::Client, corrb, status, payload)
    corr = corr_of(corrb)
    corr === nothing && return
    ok = !isempty(status) && status[1] == OK
    if corr == HEARTBEAT
        ok || return                                       # an error for an answer is not a healthy server
        info = try decode(payload) catch; return end
        (info isa NamedTuple && haskey(info, :started)) || return
        c.heard[] = time()
        if !compatible!(c, info)
            c.up[] && went_down!(c)
            return
        end
        restarted = c.server !== nothing && info.started != c.server.started
        c.server = info
        (!c.up[] || restarted) && came_up!(c)
    else
        c.heard[] = time()
        answer!(c, corr, (ok ? OK : FAILED, payload))
    end
end

"Whether the server's Julia serializes as this one does; if not, why is kept, and said once."
function compatible!(c::Client, info)
    theirs = haskey(info, :julia) ? tryparse(VersionNumber, info.julia) : nothing
    if theirs === nothing || serial_version(theirs) != serial_version()
        why = "the server runs Julia $(get(info, :julia, "of an unknown version")), this client $(VERSION)"
        why == c.incompatible || @error "ZMQService: not connecting: $why" endpoint = c.endpoint
        c.incompatible = why
        return false
    end
    c.incompatible = ""
    true
end

function answer!(c::Client, corr::UInt64, r)
    inbox = lock(() -> get(c.pending, corr, nothing), c.pending_lock)
    inbox === nothing && return     # the caller gave up, or wanted no reply
    put!(inbox, r)                  # the inbox is unbounded: the owner never waits here
    nothing
end

came_up!(c::Client) = (c.up[] = true; fire(c, c.on_connect))
function went_down!(c::Client)
    c.up[] = false
    fail_pending!(c)                # the calls in flight will not be answered
    fire(c, c.on_disconnect)
end

# Callbacks run on a task of their own, so one may call the server (whose reply this loop must read).
function fire(c::Client, fs::Vector{Any})
    for f in lock(() -> copy(fs), c.cb_lock)
        Threads.@spawn try
            Base.invokelatest(f, c)
        catch e
            @warn "ZMQService: a connection callback failed" endpoint = c.endpoint exception = (e, catch_backtrace()) maxlog = 5
        end
    end
end

"""
    on_connect(f, c::Client)

Call `f(c)` each time `c` connects to its server: the first time, after the server was gone, and
when the server restarted. Runs on a task of its own.
"""
function on_connect(f, c::Client)
    lock(() -> push!(c.on_connect, f), c.cb_lock)
    c.up[] && fire(c, Any[f])
    nothing
end

"""
    on_disconnect(f, c::Client)

Call `f(c)` when the server has not answered for `down_after` seconds. Runs on a task of its own.
"""
on_disconnect(f, c::Client) = (lock(() -> push!(c.on_disconnect, f), c.cb_lock); nothing)

"Whether the server answered within the last `down_after` seconds."
connected(c::Client) = c.up[]

"""
    wait_connected(c::Client; timeout = 5.0) -> Bool

Wait up to `timeout` seconds for `c` to be connected; whether it is.
"""
wait_connected(c::Client; timeout::Real = 5.0) =
    connected(c) || timedwait(() -> connected(c) || !isopen(c), Float64(timeout); pollint = 0.01) === :ok && connected(c)

"""
    call(c::Client, request; timeout = 10.0) -> reply

Send `request` and wait for the server's reply. Throws [`RemoteError`](@ref) when the handler threw,
[`CallTimeout`](@ref) when no reply came in `timeout` seconds, [`NotConnected`](@ref) when the server
is not there to send it to or went while it was being served, and [`Incompatible`](@ref) when the
server's Julia serializes differently.
"""
function call(c::Client, request; timeout::Real = 10.0)
    isopen(c) || throw(NotConnected(c.endpoint))
    isempty(c.incompatible) || throw(Incompatible(c.incompatible))
    corr = Threads.atomic_add!(c.counter, UInt64(1)) + UInt64(1)
    inbox = Channel{Any}(Inf)
    lock(() -> c.pending[corr] = inbox, c.pending_lock)
    r = try
        put!(c.sendq, (corr, encode(request)))
        wake!(c.dwake)
        await(inbox, time() + timeout)
    finally
        lock(() -> delete!(c.pending, corr), c.pending_lock)
    end
    r === nothing && throw(CallTimeout(timeout))
    r isa Exception && throw(r)
    status, payload = r
    status == OK ? decode(payload) : throw(RemoteError(decode(payload)))
end

"""
    call_raw(c::Client, bytes; timeout = 10.0) -> Vector{UInt8}

Send `bytes` as a request and return the reply's bytes, neither serialized: how a client the server
admits as restricted (see [`ServerCurve`](@ref)) calls it. A refusal or a failed request is thrown as
a [`RemoteError`](@ref) with its text.
"""
function call_raw(c::Client, bytes::AbstractVector{UInt8}; timeout::Real = 10.0)
    isopen(c) || throw(NotConnected(c.endpoint))
    corr = Threads.atomic_add!(c.counter, UInt64(1)) + UInt64(1)
    inbox = Channel{Any}(Inf)
    lock(() -> c.pending[corr] = inbox, c.pending_lock)
    r = try
        put!(c.sendq, (corr, Vector{UInt8}(bytes)))
        wake!(c.dwake)
        await(inbox, time() + timeout)
    finally
        lock(() -> delete!(c.pending, corr), c.pending_lock)
    end
    r === nothing && throw(CallTimeout(timeout))
    r isa Exception && throw(r)
    status, payload = r
    status == OK ? payload : throw(RemoteError(String(copy(payload))))
end
call_raw(c::Client, text::AbstractString; kw...) = call_raw(c, Vector{UInt8}(codeunits(text)); kw...)

"""
    send!(c::Client, request)

Send `request` without waiting, for no reply. It goes after the requests sent before it, and is
dropped when the server is not connected.
"""
function send!(c::Client, request)
    isopen(c) || return nothing
    put!(c.sendq, (NO_REPLY, encode(request)))
    wake!(c.dwake)
    nothing
end

const TIMED_OUT = :__zmqservice_timed_out__

# The next item in `inbox`, or `nothing` at `deadline`. A timer puts a marker in rather than closing
# the inbox, so a reply already on its way is never lost to the close.
function await(inbox::Channel, deadline::Float64)
    isready(inbox) && return take!(inbox)
    remaining = deadline - time()
    remaining > 0 || return nothing
    timer = Timer(_ -> put!(inbox, TIMED_OUT), remaining)
    try
        v = take!(inbox)
        v === TIMED_OUT ? nothing : v
    finally
        close(timer)
    end
end

# ── broadcasts ────────────────────────────────────────────────────────────────

function sub_loop(c::Client, sock::ZMQ.Socket)
    w = OwnerWake(sock)
    c.swake = w
    at = c.pub_endpoint
    try
        while c.running[]
            c.pub_endpoint == at || return :rebind       # the server moved (see `rediscover!`)
            while isready(c.subq)
                on, prefix = take!(c.subq)
                try
                    retrying(() -> on ? ZMQ.subscribe(sock, prefix) : ZMQ.unsubscribe(sock, prefix))
                catch e
                    @warn "ZMQService: a subscription could not be changed" prefix exception = e maxlog = 5
                end
            end
            if readable(sock)
                frames = recv_frames(sock)
                length(frames) >= 3 && deliver!(c, frames[1], frames[2], frames[3])
            elseif !isready(c.subq)
                park!(w)
            end
        end
        :stop
    finally
        c.swake === w && (c.swake = nothing)
        close(w)
    end
end

function deliver!(c::Client, topicb, kind, payload)
    topic = String(topicb)
    fs = lock(c.topics_lock) do
        [f for (p, f) in c.topics if startswith(topic, p)]
    end
    isempty(fs) && return
    value = try
        !isempty(kind) && kind[1] == BYTES ? payload : decode(payload)
    catch e
        @warn "ZMQService: a broadcast could not be read" topic exception = e maxlog = 5
        return
    end
    for f in fs
        try
            Base.invokelatest(f, topic, value)
        catch e
            @warn "ZMQService: a subscription callback failed" topic exception = (e, catch_backtrace()) maxlog = 5
        end
    end
end

"""
    subscribe(f, c::Client, prefix)

Call `f(topic, value)` for each broadcast whose topic begins with `prefix` (`""` for all of them).
`value` is the published value, or the `Vector{UInt8}` of a [`publish_bytes`](@ref). `f` runs on the
task that owns the broadcast socket, one message after another: keep it short. Subscribing to a
prefix already held replaces its callback.
"""
function subscribe(f, c::Client, prefix::AbstractString = "")
    isempty(c.pub_endpoint) && throw(ArgumentError("this client has no broadcast endpoint"))
    fresh = lock(c.topics_lock) do
        fresh = !haskey(c.topics, prefix)
        c.topics[String(prefix)] = f
        fresh
    end
    fresh && sub_change!(c, true, prefix)
    nothing
end

"Stop receiving broadcasts under `prefix`."
function unsubscribe(c::Client, prefix::AbstractString = "")
    held = lock(() -> pop!(c.topics, String(prefix), nothing) !== nothing, c.topics_lock)
    held && sub_change!(c, false, prefix)
    nothing
end

function sub_change!(c::Client, on::Bool, prefix)
    put!(c.subq, (on, String(prefix)))
    wake!(c.swake)
end

"""
    close(c::Client; exiting = false)

Close the connection. Calls waiting for a reply throw [`NotConnected`](@ref). With `exiting` (a close
as the process exits) nothing waits, and the context is left to the operating system.
"""
function Base.close(c::Client; exiting::Bool = false)
    Threads.atomic_xchg!(c.running, false) || return nothing
    c.exiting = exiting
    wake!(c.dwake); wake!(c.swake)
    exiting && return nothing
    for t in (c.dtask, c.stask)
        wait_task(t, 3.0) || @warn "ZMQService: a socket's task has not finished; its context is left open" endpoint = c.endpoint
    end
    nothing
end
