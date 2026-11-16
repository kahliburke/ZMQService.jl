# The client: requests on a DEALER, broadcasts on a SUB, each socket owned by a task of its own.

"""
    Client(endpoint, pub_endpoint = ""; heartbeat = 1.0)
    Client(info::ServiceInfo; heartbeat = 1.0)

A connection to a [`Server`](@ref): [`call`](@ref) it, [`send!`](@ref) it requests that want no
reply, and [`subscribe`](@ref) to its broadcasts (when there is a `pub_endpoint`).

The client pings the server every `heartbeat` seconds. It counts as [`connected`](@ref) from the
first answer until none has come for three intervals, and [`on_connect`](@ref) callbacks run each
time it connects, including to a server that restarted, which is where a client re-reads state it
keeps. ZMQ reconnects by itself, and the subscriptions go with it.

A request is only sent while the server is connected; otherwise `call` throws
[`NotConnected`](@ref) at once rather than leave it queued to arrive after the caller has gone on.
"""
mutable struct Client
    endpoint::String
    pub_endpoint::String
    heartbeat::Float64
    ctx::ZMQ.Context
    running::Threads.Atomic{Bool}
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
    server::Any                       # the server's last answer to a ping: (name, pid, started)
    on_connect::Vector{Any}
    on_disconnect::Vector{Any}
    dwake::Union{Wake,Nothing}
    swake::Union{Wake,Nothing}
    dtask::Union{Task,Nothing}
    stask::Union{Task,Nothing}
end

function Client(endpoint::AbstractString, pub_endpoint::AbstractString = ""; heartbeat::Real = 1.0)
    ctx = ZMQ.Context()
    dealer = sub = nothing
    try
        dealer = new_socket(ctx, ZMQ.DEALER)
        dealer.linger = 0
        dealer.sndhwm = 1000
        dealer.immediate = true    # queue only to a connected server: a request never arrives late
        heartbeat!(dealer, heartbeat)
        connect(dealer, endpoint)
        if !isempty(pub_endpoint)
            sub = new_socket(ctx, ZMQ.SUB)
            sub.linger = 0
            heartbeat!(sub, heartbeat)
            connect(sub, pub_endpoint)
        end
    catch
        dealer === nothing || close(dealer)
        sub === nothing || close(sub)
        close(ctx)
        rethrow()
    end
    c = Client(String(endpoint), String(pub_endpoint), Float64(heartbeat), ctx, Threads.Atomic{Bool}(true),
               Channel{Tuple{UInt64,Vector{UInt8}}}(Inf), Dict{UInt64,Channel{Any}}(), ReentrantLock(),
               Threads.Atomic{UInt64}(0), Channel{Tuple{Bool,String}}(Inf), Dict{String,Any}(), ReentrantLock(),
               Threads.Atomic{Bool}(false), Threads.Atomic{Float64}(0.0), nothing, Any[], Any[],
               nothing, nothing, nothing, nothing)
    c.dtask = Threads.@spawn dealer_loop(c, dealer)
    sub === nothing || (c.stask = Threads.@spawn sub_loop(c, sub))
    c
end

Client(info::ServiceInfo; kw...) = Client(info.endpoint, info.pub_endpoint; kw...)

Base.isopen(c::Client) = c.running[]
Base.show(io::IO, c::Client) =
    print(io, "Client(", c.endpoint, isopen(c) ? (connected(c) ? ", connected" : ", not connected") : ", closed", ")")

# ── requests ──────────────────────────────────────────────────────────────────

const PING = encode(Ping())

function dealer_loop(c::Client, sock::ZMQ.Socket)
    w = Wake(sock; tick = 0.1)
    c.dwake = w
    pinged = 0.0
    try
        while c.running[]
            t = time()
            if c.heartbeat > 0 && t - pinged >= (c.up[] ? c.heartbeat : 0.1)
                pinged = t
                writable(sock) && send_frames(sock, (corr_bytes(HEARTBEAT), PING))
                c.up[] && t - c.heard[] > 3c.heartbeat && went_down!(c)
            end
            while isready(c.sendq)
                corr, payload = take!(c.sendq)
                if writable(sock)
                    send_frames(sock, (corr_bytes(corr), payload))
                else
                    answer!(c, corr, NotConnected(c.endpoint))
                end
            end
            if readable(sock)
                frames = recv_frames(sock)
                length(frames) >= 3 && take_reply!(c, frames[1], frames[2], frames[3])
            elseif !isready(c.sendq)
                park!(w)
            end
        end
    catch e
        c.running[] && @error "ZMQService: the client's request loop stopped" endpoint = c.endpoint exception = (e, catch_backtrace())
    finally
        c.running[] = false
        close(w)
        close(sock)
        lock(c.pending_lock) do
            for inbox in values(c.pending)
                try put!(inbox, NotConnected(c.endpoint)) catch end
            end
        end
    end
end

function take_reply!(c::Client, corrb, status, payload)
    corr = corr_of(corrb)
    corr === nothing && return
    c.heard[] = time()
    if corr == HEARTBEAT
        info = try decode(payload) catch; nothing end
        restarted = c.server !== nothing && info !== nothing && info.started != c.server.started
        c.server = info
        (!c.up[] || restarted) && came_up!(c)
    else
        c.up[] || came_up!(c)
        answer!(c, corr, (isempty(status) ? FAILED : status[1], payload))
    end
end

function answer!(c::Client, corr::UInt64, r)
    inbox = lock(() -> get(c.pending, corr, nothing), c.pending_lock)
    inbox === nothing && return     # the caller gave up, or wanted no reply
    try put!(inbox, r) catch end
    nothing
end

came_up!(c::Client) = (c.up[] = true; fire(c.on_connect, c))
went_down!(c::Client) = (c.up[] = false; fire(c.on_disconnect, c))

# Callbacks run on a task of their own, so one may call the server (whose reply this loop must read).
fire(fs::Vector{Any}, c::Client) = for f in copy(fs)
    Threads.@spawn try
        Base.invokelatest(f, c)
    catch e
        @warn "ZMQService: a connection callback failed" endpoint = c.endpoint exception = (e, catch_backtrace()) maxlog = 5
    end
end

"""
    on_connect(f, c::Client)

Call `f(c)` each time `c` connects to its server: the first time, after the server was gone, and
when the server restarted. Runs on a task of its own.
"""
on_connect(f, c::Client) = (push!(c.on_connect, f); c.up[] && fire(Any[f], c); nothing)

"""
    on_disconnect(f, c::Client)

Call `f(c)` when the server has not answered for three heartbeats. Runs on a task of its own.
"""
on_disconnect(f, c::Client) = (push!(c.on_disconnect, f); nothing)

"Whether the server answered within the last three heartbeats."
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
[`CallTimeout`](@ref) when no reply came in `timeout` seconds, and [`NotConnected`](@ref) when the
server is not there to send it to.
"""
function call(c::Client, request; timeout::Real = 10.0)
    isopen(c) || throw(NotConnected(c.endpoint))
    corr = Threads.atomic_add!(c.counter, UInt64(1)) + UInt64(1)
    inbox = Channel{Any}(1)
    lock(() -> c.pending[corr] = inbox, c.pending_lock)
    r = try
        put!(c.sendq, (corr, encode(request)))
        w = c.dwake
        w === nothing || wake!(w)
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
    send!(c::Client, request)

Send `request` without waiting, for no reply. It goes after the requests sent before it, and is
dropped when the server is not connected.
"""
function send!(c::Client, request)
    isopen(c) || return nothing
    put!(c.sendq, (NO_REPLY, encode(request)))
    w = c.dwake
    w === nothing || wake!(w)
    nothing
end

const TIMED_OUT = :__zmqservice_timed_out__

# The next item in `inbox`, or `nothing` at `deadline`. A timer puts a marker in rather than closing it.
function await(inbox::Channel, deadline::Float64)
    isready(inbox) && return take!(inbox)
    remaining = deadline - time()
    remaining > 0 || return nothing
    timer = Timer(_ -> (try put!(inbox, TIMED_OUT) catch end), remaining)
    try
        v = take!(inbox)
        v === TIMED_OUT ? nothing : v
    catch
        nothing
    finally
        close(timer)
    end
end

# ── broadcasts ────────────────────────────────────────────────────────────────

function sub_loop(c::Client, sock::ZMQ.Socket)
    w = Wake(sock)
    c.swake = w
    try
        while c.running[]
            while isready(c.subq)
                on, prefix = take!(c.subq)
                on ? ZMQ.subscribe(sock, prefix) : ZMQ.unsubscribe(sock, prefix)
            end
            if readable(sock)
                frames = recv_frames(sock)
                length(frames) >= 3 && deliver!(c, frames[1], frames[2], frames[3])
            elseif !isready(c.subq)
                park!(w)
            end
        end
    catch e
        c.running[] && @error "ZMQService: the client's broadcast loop stopped" endpoint = c.pub_endpoint exception = (e, catch_backtrace())
    finally
        close(w)
        close(sock)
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
    w = c.swake
    w === nothing || wake!(w)
end

"""
    close(c::Client)

Close the connection. Calls waiting for a reply throw [`NotConnected`](@ref).
"""
function Base.close(c::Client)
    Threads.atomic_xchg!(c.running, false) || return nothing
    for w in (c.dwake, c.swake)
        w === nothing || wake!(w)
    end
    wait_task(c.dtask, 2.0)
    wait_task(c.stask, 2.0)
    close(c.ctx)
    nothing
end
