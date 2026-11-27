# Socket handling shared by the server and the client, from KaimonGate's and KaimonSlate's (their
# lessons kept with the code). Every socket here is used by one task, its owner, which also closes it:
# libzmq sockets are not safe across threads, and a close racing a recv is a use-after-free. Other
# tasks hand the owner work through a channel and wake it. A socket is made and bound on the task that
# constructs its server or client, before the owner starts, which hands it over safely.

# ── making sockets ────────────────────────────────────────────────────────────

# Thread-safe socket *construction*. ZMQ.jl appends every new Socket to its Context's
# `sockets::Vector{WeakRef}` with an UNLOCKED `push!`; concurrent construction races that push!, and a
# resize frees the backing Memory under a concurrent GC scan of the WeakRef array (heap corruption in
# `gc_sweep_pool`). One lock around construction closes the window.
const SOCKET_LOCK = ReentrantLock()

"""
    new_socket(ctx, type) -> Socket

A socket on `ctx`. ZMQ.jl never removes a socket's WeakRef from `ctx.sockets` on close, so the array
grows under churn; the collected ones are pruned here while the lock is held.
"""
new_socket(ctx::ZMQ.Context, typ) = lock(SOCKET_LOCK) do
    prune_sockets!(ctx)
    ZMQ.Socket(ctx, typ)
end

# Only `value === nothing` weakrefs are removed, never a live one. Guarded: reaches one ZMQ.jl
# internal (`getfield(ctx, :sockets)`).
function prune_sockets!(ctx::ZMQ.Context)
    sk = try getfield(ctx, :sockets) catch; return end
    sk isa AbstractVector && length(sk) >= 64 && filter!(w -> !(w isa WeakRef) || w.value !== nothing, sk)
    nothing
end

"Run `f` as a socket's owner: on the interactive pool when there is one, so busy user code on the default pool does not starve it."
spawn_owner(f) = Threads.nthreads(:interactive) > 0 ? Threads.@spawn(:interactive, f()) : Threads.@spawn(f())

# ── options ───────────────────────────────────────────────────────────────────

zmq_error(what) = (en = ZMQ.lib.zmq_errno(); error("ZMQService: $what failed: $(unsafe_string(ZMQ.lib.zmq_strerror(en))) (errno $en)"))

"Set an integer (Cint) socket option by its libzmq number, for the options ZMQ.jl has no property for."
function setopt!(sock::ZMQ.Socket, opt::Integer, v::Integer)
    ZMQ.lib.zmq_setsockopt(sock, Cint(opt), Ref{Cint}(v), sizeof(Cint)) == 0 || zmq_error("setsockopt($opt)")
    nothing
end
"Set a 64-bit integer socket option."
function setopt64!(sock::ZMQ.Socket, opt::Integer, v::Integer)
    ZMQ.lib.zmq_setsockopt(sock, Cint(opt), Ref{Int64}(v), sizeof(Int64)) == 0 || zmq_error("setsockopt($opt)")
    nothing
end
"Set a string socket option, its length passed without a NUL (40 for a Z85 key)."
function setopt!(sock::ZMQ.Socket, opt::Integer, s::AbstractString)
    b = codeunits(String(s))
    GC.@preserve b (ZMQ.lib.zmq_setsockopt(sock, Cint(opt), pointer(b), length(b)) == 0 || zmq_error("setsockopt($opt)"))
    nothing
end

const ZMQ_MAXMSGSIZE = 22
const ZMQ_CURVE_SERVER = 47
const ZMQ_CURVE_PUBLICKEY = 48
const ZMQ_CURVE_SECRETKEY = 49
const ZMQ_CURVE_SERVERKEY = 50
const ZMQ_ZAP_DOMAIN = 55
const ZMQ_HEARTBEAT_IVL = 75
const ZMQ_HEARTBEAT_TIMEOUT = 77
const ZMQ_XPUB_VERBOSER = 78
# A draft option in libzmq 4.3, in ZeroMQ_jll's build: with it, a ZAP domain no handler answers refuses.
const ZMQ_ZAP_ENFORCE_DOMAIN = 93

"""
Have libzmq send ZMTP heartbeats on `sock` every `ivl` seconds and drop a peer that has not answered
in `3ivl`, so a peer gone without closing (a killed process, a lost network) is noticed: an XPUB then
counts its subscriptions gone. They run on libzmq's own thread, so a GC pause does not hold them up.
"""
function heartbeat!(sock::ZMQ.Socket, ivl::Real)
    ivl > 0 || return nothing
    setopt!(sock, ZMQ_HEARTBEAT_IVL, round(Int, 1000ivl))
    setopt!(sock, ZMQ_HEARTBEAT_TIMEOUT, round(Int, 3000ivl))
end

"""
Refuse messages larger than `n` bytes on `sock`: libzmq drops the peer that sends one. A frame is only
deserialized once it is in, and a malformed or oversized payload can corrupt the heap as it is read.
"""
max_message!(sock::ZMQ.Socket, n::Integer) = n > 0 ? setopt64!(sock, ZMQ_MAXMSGSIZE, n) : nothing

# ── errors ────────────────────────────────────────────────────────────────────

# ZMQ.jl raises StateError for every errno other than EAGAIN, carrying only the strerror text. EINTR
# (a signal landed during the call, a child's SIGCHLD say) is transient and the socket is fine; ETERM
# and ENOTSOCK mean it will never deliver again. Compare with the same zmq_strerror ZMQ.jl used.
errno_text(errno::Integer) = unsafe_string(ZMQ.lib.zmq_strerror(Cint(errno)))

"Whether `e` is a ZMQ call interrupted by a signal (EINTR): nothing was done, and the call is made again."
function interrupted(e)
    e isa ZMQ.StateError || return false
    msg = String(e.msg)
    msg == errno_text(Libc.EINTR) || occursin("Interrupted system call", msg)
end

"""
`f()`, made again while a signal interrupts it. Each socket call is retried on its own, never a step
made of several: retrying a whole message after one of its parts went would send that part twice,
and a message half sent has the next one's parts joined to it.
"""
function retrying(f)
    while true
        try
            return f()
        catch e
            interrupted(e) || rethrow()
        end
    end
end

# ── reading and writing ───────────────────────────────────────────────────────

events(sock::ZMQ.Socket) = retrying(() -> sock.events)
"Whether `sock` has a message to read now. Reading EVENTS also resets the socket's edge-triggered descriptor."
readable(sock::ZMQ.Socket) = (events(sock) & ZMQ.POLLIN) != 0
"Whether `sock` can take a message now without waiting."
writable(sock::ZMQ.Socket) = (events(sock) & ZMQ.POLLOUT) != 0

# Receive with `recv(sock, Vector{UInt8})`, which goes through ZMQ.jl's stack-allocated `_Message` (no
# finalizer), copies the bytes out and closes it at once. `recv(sock)` returns a `Message`, whose
# finalizer runs `zmq_msg_close` on whichever thread the GC finalizes it, which segfaults when that is
# a worker thread mid-computation.
"A frame's bytes."
recv_bytes(sock::ZMQ.Socket) = retrying(() -> recv(sock, Vector{UInt8}))

# A frame with the ZAP user id of the connection it came on, which libzmq keeps on the received message.
# The message is a `zmq_msg_t` allocated here and closed before returning, so no `Message` is left for a
# finalizer to close on another thread (see `recv_bytes`).
const MSG_T_BYTES = 64

"A frame's bytes and its connection's ZAP user id (`\"\"` with none). Call when the socket is `readable`."
function recv_bytes_from(sock::ZMQ.Socket)
    m = Libc.malloc(MSG_T_BYTES)
    m == C_NULL && throw(OutOfMemoryError())
    try
        ccall((:zmq_msg_init, ZMQ.lib.libzmq), Cint, (Ptr{Cvoid},), m)
        while true
            rc = ccall((:zmq_msg_recv, ZMQ.lib.libzmq), Cint, (Ptr{Cvoid}, Ptr{Cvoid}, Cint), m, sock, 0)
            rc >= 0 && break
            Libc.errno() == Libc.EINTR && continue           # a signal interrupted it: again
            throw(ZMQ.StateError(unsafe_string(ZMQ.lib.zmq_strerror(Libc.errno()))))
        end
        n = ccall((:zmq_msg_size, ZMQ.lib.libzmq), Csize_t, (Ptr{Cvoid},), m)
        p = ccall((:zmq_msg_data, ZMQ.lib.libzmq), Ptr{UInt8}, (Ptr{Cvoid},), m)
        bytes = unsafe_wrap(Array, p, n) |> copy
        u = ccall((:zmq_msg_gets, ZMQ.lib.libzmq), Ptr{Cchar}, (Ptr{Cvoid}, Cstring), m, "User-Id")
        bytes, u == C_NULL ? "" : unsafe_string(u)
    finally
        ccall((:zmq_msg_close, ZMQ.lib.libzmq), Cint, (Ptr{Cvoid},), m)
        Libc.free(m)
    end
end

"""
    recv_frames_from(sock) -> (frames, user)

All the frames of the message waiting on `sock`, and the ZAP user id of the connection they came on,
read from the last frame (a ROUTER's identity frame is its own, not the connection's).
"""
function recv_frames_from(sock::ZMQ.Socket)
    frames = Vector{UInt8}[]
    user = ""
    while true
        bytes, user = recv_bytes_from(sock)
        push!(frames, bytes)
        retrying(() -> sock.rcvmore) || break
    end
    frames, user
end

"All the frames of the message waiting on `sock` (call when it is `readable`): once its first is in, the rest are too."
function recv_frames(sock::ZMQ.Socket)
    frames = Vector{UInt8}[recv_bytes(sock)]
    while retrying(() -> sock.rcvmore)
        push!(frames, recv_bytes(sock))
    end
    frames
end

# One message part, without waiting: `true` once libzmq has it, `false` when the socket cannot take it
# now. ZMQ.jl's `send` ignores `sndtimeo` and waits on the socket for as long as it is not writable,
# which is for good on a socket whose peer has gone, and a peer can go between a writability check and
# the send. The bytes are copied by libzmq here: no zero-copy `Message`, whose free callback runs on
# libzmq's own thread.
function send_now(sock::ZMQ.Socket, data::Union{String,Vector{UInt8}}; more::Bool = false)
    flags = ZMQ.lib.ZMQ_DONTWAIT | (more ? ZMQ.lib.ZMQ_SNDMORE : 0)
    while true
        rc = GC.@preserve data ZMQ.lib.zmq_send(sock, pointer(data), sizeof(data), flags)
        rc >= 0 && return true
        err = ZMQ.lib.zmq_errno()                # read at once, before anything else can set it
        err == Libc.EAGAIN && return false
        err == Libc.EINTR && continue
        throw(ZMQ.StateError(errno_text(err)))
    end
end

"""
    send_frames(sock, frames) -> Bool

Send `frames` as one message without waiting: whether it went. Either all of it goes or none: libzmq
takes a message's later parts once it has taken its first.
"""
function send_frames(sock::ZMQ.Socket, frames)
    n = length(frames)
    send_now(sock, frames[1]; more = n > 1) || return false
    for i in 2:n
        send_now(sock, frames[i]; more = i < n) || error("ZMQService: libzmq refused part $i of a message whose first part it took")
    end
    true
end

# ── waiting ───────────────────────────────────────────────────────────────────
#
# ZMQ.jl serves a recv with `rcvtimeo` set by calling `poll_fd`, i.e. a new libuv poll handle on the
# socket for each wait. Unix shares one handle per fd, so that is cheap there. Windows gives every
# watcher its own handle, and libuv does not support several on one socket: replies arrive hundreds of
# milliseconds to tens of seconds late, and the event loop can stall with them. So `rcvtimeo` is never
# set here, and an owner waits on the socket's own watcher.

"""
    OwnerWake(sock; tick = 0.25)

Parks the task that owns `sock` until the socket may be readable, another task calls `wake!` (it
queued work for the owner), or `tick` seconds pass (so the owner still rechecks its run flag).

A watcher task waits on the socket's own watcher and forwards each signal. ZMQ's descriptor is
edge-triggered and resets when the owner reads `sock.events`, so the watcher then waits for the owner
to re-arm it (`park!`) before waiting again; waiting straight away would spin on a signal the owner
has not consumed. The watcher is an `@async` child, so it shares the owner's thread, which is free
whenever the owner is parked. (ZMQ.jl's `send` and `recv` notify a socket's waiters without the I/O
lock; that is safe here only because the waiter shares the owner's thread.)

`close` takes no I/O lock and touches no libuv handle, because the owner may be closing it while the
process exits from inside libuv's own loop, which holds that lock. The tick timer closes itself on
its next firing, and the watcher ends at the socket's next event or its close.
"""
mutable struct OwnerWake
    sock::ZMQ.Socket
    wake::Base.Event
    rearm::Base.Event
    tick::Timer
    open::Threads.Atomic{Bool}
end

function OwnerWake(sock::ZMQ.Socket; tick::Real = 0.25)
    wake = Base.Event(true)
    open = Threads.Atomic{Bool}(true)
    timer = Timer(t -> open[] ? notify(wake) : close(t), tick; interval = tick)
    w = OwnerWake(sock, wake, Base.Event(true), timer, open)
    @async try
        while w.open[]
            try
                wait(sock)
            catch
                break            # socket closed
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

"Wake the owner: work is waiting for it (a reply to send, a message to publish). Any thread."
wake!(w::OwnerWake) = (notify(w.wake); nothing)
wake!(::Nothing) = nothing

"Park until the socket may be readable, `wake!`, or a tick. Call after `sock.events` showed nothing to read."
park!(w::OwnerWake) = (notify(w.rearm); wait(w.wake); nothing)

function Base.close(w::OwnerWake)
    w.open[] = false
    notify(w.rearm)
    notify(w.wake)
    nothing
end

# ── supervision ───────────────────────────────────────────────────────────────
#
# An owner loop is the whole of its socket's service. If it exits while its server or client runs,
# peers get no answers while the process, the bound socket and the run flag all look healthy. So an
# owner runs its loop under `supervise`, which respawns it after a backoff, on a fresh socket if the
# old one is dead.

"""
    supervise(loop, sock, rebuild, running, what) -> the socket owned last

Run `loop(sock)` for as long as `running[]`. The loop returns `:stop` once it should stop, `:rebind`
when its socket must be made afresh (a client's server moved); any other exit is logged and the
loop run again after a backoff, on a new socket from `rebuild()` if the old one no longer answers.
"""
function supervise(loop, sock::ZMQ.Socket, rebuild, running::Threads.Atomic{Bool}, what::AbstractString)
    backoff = 0.1
    while running[]
        t0 = time(); err = nothing; r = nothing
        try
            r = loop(sock)
        catch e
            err = (e, catch_backtrace())
        end
        running[] || break
        fresh = r === :rebind
        if !fresh
            time() - t0 > 60.0 && (backoff = 0.1)          # a healthy stretch before the fault resets the backoff
            err === nothing ? @warn("ZMQService: $what returned while running; respawning", backoff) :
                              @error("ZMQService: $what died; respawning", exception = err, backoff)
            sleep_while(running, backoff)
            backoff = min(2backoff, 5.0)
            running[] || break
        end
        if fresh || !socket_alive(sock)
            try
                try close(sock) catch end
                sock = rebuild()
                @warn "ZMQService: $what's socket was rebuilt"
            catch e
                @error "ZMQService: $what could not rebuild its socket; will retry" exception = (e, catch_backtrace())
                fresh && sleep_while(running, 1.0)
            end
        end
    end
    sock
end

"Whether `sock` is open and still answers a getsockopt."
socket_alive(sock::ZMQ.Socket) = isopen(sock) && (try sock.events; true catch; false end)

"sleep(s), returning early once `running` is false, so a backoff never holds up a close."
function sleep_while(running::Threads.Atomic{Bool}, s::Real)
    deadline = time() + s
    while running[] && time() < deadline
        sleep(clamp(deadline - time(), 0.001, 0.05))
    end
end

# ── endpoints ─────────────────────────────────────────────────────────────────

# `sun_path` in `sockaddr_un` holds the socket path plus its NUL terminator, 104 bytes on macOS/BSD and
# 108 on Linux, so the usable path is one byte less. Left to ZMQ, an overflow surfaces from `bind` as a
# bare "File name too long" naming neither the path nor the directory behind it.
const IPC_PATH_MAX = Sys.isbsd() ? 103 : 107

"An `ipc://` endpoint for `path`, or an error naming the path when the system cannot bind one that long."
function ipc_endpoint(path::AbstractString)
    ncodeunits(path) <= IPC_PATH_MAX ||
        error("the socket path $path is $(ncodeunits(path)) bytes; this system allows $IPC_PATH_MAX. Use a shorter directory.")
    "ipc://" * path
end

"An IPC endpoint's file, or nothing for another transport."
ipc_path(endpoint::AbstractString) = startswith(endpoint, "ipc://") ? endpoint[7:end] : nothing

"The endpoint `sock` is bound to, with a port asked for as 0 resolved to the one it got."
bound_endpoint(sock::ZMQ.Socket) = String(rstrip(sock.last_endpoint, '\0'))

"Wait up to `secs` for `t` to finish (at once for the task asking: it cannot wait on itself)."
function wait_task(t::Union{Task,Nothing}, secs::Real)
    (t === nothing || t === current_task()) && return true
    timedwait(() -> istaskdone(t), Float64(secs); pollint = 0.01) === :ok
end
