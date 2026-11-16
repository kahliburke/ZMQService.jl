# Socket handling shared by the server and the client. Every socket here has one owning task, which is
# the only one to touch it, from its making to its closing: libzmq sockets are not safe across threads.
# Other tasks hand the owner work through a channel and wake it.

"Socket construction is serialized: ZMQ.jl records each new socket in its context with an unlocked `push!`."
const SOCKET_LOCK = ReentrantLock()

"""
    new_socket(ctx, type) -> Socket

A socket on `ctx`. ZMQ.jl keeps a weak reference to every socket a context made and never drops
them, so the collected ones are pruned here while the lock is held.
"""
new_socket(ctx::ZMQ.Context, typ) = lock(SOCKET_LOCK) do
    prune_sockets!(ctx)
    ZMQ.Socket(ctx, typ)
end

function prune_sockets!(ctx::ZMQ.Context)
    sk = try getfield(ctx, :sockets) catch; return end
    sk isa AbstractVector && length(sk) >= 64 && filter!(w -> !(w isa WeakRef) || w.value !== nothing, sk)
    nothing
end

"Set an integer socket option by its libzmq number, for the options ZMQ.jl has no property for."
function setopt!(sock::ZMQ.Socket, opt::Integer, v::Integer)
    ZMQ.lib.zmq_setsockopt(sock, Cint(opt), Ref{Cint}(v), sizeof(Cint)) == 0 ||
        error("zmq_setsockopt($opt, $v) failed: errno $(ZMQ.lib.zmq_errno())")
    nothing
end

const ZMQ_HEARTBEAT_IVL = 75
const ZMQ_HEARTBEAT_TIMEOUT = 77
const ZMQ_XPUB_VERBOSER = 78

"""
Have libzmq send ZMTP heartbeats on `sock` every `ivl` seconds and drop a peer that has not answered
in `3ivl`, so a peer gone without closing (a killed process, a lost network) is noticed: an XPUB then
counts its subscriptions gone.
"""
function heartbeat!(sock::ZMQ.Socket, ivl::Real)
    ivl > 0 || return nothing
    setopt!(sock, ZMQ_HEARTBEAT_IVL, round(Int, 1000ivl))
    setopt!(sock, ZMQ_HEARTBEAT_TIMEOUT, round(Int, 3000ivl))
end

"A frame's bytes (through ZMQ.jl's stack message, so no finalizer-bearing `Message` reaches the GC)."
recv_bytes(sock::ZMQ.Socket) = recv(sock, Vector{UInt8})

"Whether `sock` has a message to read now. Reading EVENTS also resets the socket's edge-triggered descriptor."
readable(sock::ZMQ.Socket) = (sock.events & ZMQ.POLLIN) != 0
"Whether `sock` can take a message now without waiting."
writable(sock::ZMQ.Socket) = (sock.events & ZMQ.POLLOUT) != 0

"All the frames of the message waiting on `sock` (call when it is `readable`)."
function recv_frames(sock::ZMQ.Socket)
    frames = Vector{UInt8}[recv_bytes(sock)]
    while sock.rcvmore
        push!(frames, recv_bytes(sock))
    end
    frames
end

"Send `frames` as one message."
function send_frames(sock::ZMQ.Socket, frames)
    n = length(frames)
    for (i, f) in enumerate(frames)
        send(sock, f; more = i < n)
    end
    nothing
end

"""
    Wake(sock; tick = 0.25)

Parks a socket's owning task until the socket may be readable, another task calls `wake!` (it queued
work for the owner), or `tick` seconds pass, so the owner rechecks whether it should stop and does
its periodic work.

A watcher task waits on the socket's descriptor and forwards each signal. ZMQ's descriptor is edge
triggered and resets when the owner reads `sock.events`, so the watcher then waits for the owner to
re-arm it (`park!`) before waiting again; waiting straight away would spin on a signal the owner has
not consumed. The watcher is an `@async` child, so it shares the owner's thread, which is free
whenever the owner is parked.

`close` touches no libuv handle and takes no I/O lock, since it may run while the process exits
from inside libuv's loop. The tick timer closes itself on its next firing, and the watcher ends at
the socket's next event or its close.
"""
mutable struct Wake
    wake::Base.Event
    rearm::Base.Event
    tick::Timer
    open::Threads.Atomic{Bool}
end

function Wake(sock::ZMQ.Socket; tick::Real = 0.25)
    wake = Base.Event(true)
    open = Threads.Atomic{Bool}(true)
    timer = Timer(t -> open[] ? notify(wake) : close(t), tick; interval = tick)
    w = Wake(wake, Base.Event(true), timer, open)
    @async try
        while w.open[]
            try
                wait(sock)
            catch
                break
            end
            w.open[] || break
            notify(w.wake)
            wait(w.rearm)
        end
    finally
        notify(w.wake)
    end
    w
end

"Wake the owner: work is waiting for it. Any thread."
wake!(w::Wake) = (notify(w.wake); nothing)

"Park until the socket may be readable, `wake!`, or a tick. Call after `sock.events` showed nothing to read."
park!(w::Wake) = (notify(w.rearm); wait(w.wake); nothing)

function Base.close(w::Wake)
    w.open[] = false
    notify(w.rearm)
    notify(w.wake)
    nothing
end

"""
Whether `e` is a ZMQ call interrupted by a signal (EINTR): the socket is fine and the call is made
again. ZMQ.jl raises a `StateError` with only the error's text, so it is told by that text.
"""
function interrupted(e)
    e isa ZMQ.StateError || return false
    msg = String(e.msg)
    msg == unsafe_string(ZMQ.lib.zmq_strerror(Cint(Libc.EINTR))) || occursin("Interrupted system call", msg)
end

"""
    own!(step, running, what)

A socket owner's loop: `step()` while `running[]`. A call a signal interrupted is made again; any other
error ends the loop, logged, and the owner closes its socket after.
"""
function own!(step, running::Threads.Atomic{Bool}, what::AbstractString)
    while running[]
        try
            step()
        catch e
            interrupted(e) && continue
            running[] && @error "ZMQService: $what stopped" exception = (e, catch_backtrace())
            return
        end
    end
end

"The longest a socket's path may be on this system (`sun_path` less its terminating NUL)."
const IPC_PATH_MAX = Sys.isbsd() ? 103 : 107

"An `ipc://` endpoint for `path`, or an error naming the path when the system cannot bind one that long."
function ipc_endpoint(path::AbstractString)
    ncodeunits(path) <= IPC_PATH_MAX ||
        error("the socket path $path is $(ncodeunits(path)) bytes; this system allows $IPC_PATH_MAX. Use a shorter directory.")
    "ipc://" * path
end

"The endpoint `sock` is bound to, with a port asked for as 0 resolved to the one it got."
bound_endpoint(sock::ZMQ.Socket) = String(rstrip(sock.last_endpoint, '\0'))

"Wait up to `secs` for `t` to finish."
function wait_task(t::Union{Task,Nothing}, secs::Real)
    t === nothing && return true
    timedwait(() -> istaskdone(t), Float64(secs); pollint = 0.01) === :ok
end

"""
Close `ctx` once the tasks owning its sockets have closed them. Closing a context closes the sockets
still open on it, from this task, so while an owner has not finished, the context is left open (and
said so) rather than have its socket closed under it.
"""
function close_ctx(ctx::ZMQ.Context, owners, what)
    if all(t -> wait_task(t, 2.0), owners)
        close(ctx)
    else
        @warn "ZMQService: a socket's task has not finished; its context is left open" what
    end
    nothing
end
