using Test
using ZMQService
using ZMQService: Ping

"A short directory for IPC sockets (a system temp path can be too long for one)."
shortdir() = mktempdir(Sys.isapple() ? "/tmp" : tempdir())

"Wait for `f()` to be true, up to `secs`."
eventually(f, secs = 5.0) = timedwait(f, secs; pollint = 0.01) === :ok

@testset "ZMQService" begin
    @testset "calls" begin
        dir = shortdir()
        s = Server(req -> req.op === :add ? req.a + req.b : error("no such op: $(req.op)"); name = "calc", dir)
        try
            info = discover(joinpath(dir, "calc.toml"))
            @test info !== nothing && info.pid == getpid() && info.endpoint == s.endpoint
            c = Client(info)
            try
                @test wait_connected(c)
                @test call(c, (op = :add, a = 2, b = 3)) == 5
                e = try call(c, (op = :mul, a = 2, b = 3)); nothing catch e; e end
                @test e isa RemoteError && occursin("no such op: mul", e.msg)
                @test c.server.name == "calc"
                @test call(c, Ping()).pid == getpid()
            finally
                close(c)
            end
            @test_throws ErrorException Server(identity; name = "calc", dir)   # not over a live one
        finally
            close(s)
        end
        @test !isfile(joinpath(dir, "calc.toml"))
    end

    @testset "one client's requests in order, clients at once" begin
        dir = shortdir()
        log = Channel{Any}(Inf)
        gate = Base.Event()
        s = Server(; name = "order", dir) do req
            req.who === :slow && wait(gate)
            put!(log, (req.who, req.k))
            req.k
        end
        a = Client(discover(joinpath(dir, "order.toml")))
        b = Client(discover(joinpath(dir, "order.toml")))
        try
            @test wait_connected(a) && wait_connected(b)
            send!(a, (who = :slow, k = 0))
            send!(a, (who = :a, k = 1)); send!(a, (who = :a, k = 2))
            t = Threads.@spawn call(a, (who = :a, k = 3))
            sleep(0.05)
            @test call(b, (who = :b, k = 9)) == 9       # not held behind a's slow request
            @test !istaskdone(t)
            notify(gate)
            @test fetch(t) == 3
            close(log)
            got = collect(log)
            @test got[1] == (:b, 9)
            @test [k for (w, k) in got if w !== :b] == [0, 1, 2, 3]
        finally
            close(a); close(b); close(s)
        end
    end

    @testset "timeouts and a missing server" begin
        dir = shortdir()
        s = Server(req -> (sleep(req); req); name = "slow", dir)
        c = Client(s.endpoint, s.pub_endpoint)
        try
            @test wait_connected(c)
            @test_throws CallTimeout call(c, 0.5; timeout = 0.1)
            close(s)
            @test eventually(() -> !connected(c), 9.0)
            @test_throws NotConnected call(c, 0.0)
        finally
            close(c); close(s)
        end
    end

    @testset "broadcasts" begin
        dir = shortdir()
        s = Server(identity; name = "pub", dir)
        joins = Channel{String}(Inf); leaves = Channel{String}(Inf)
        on_subscribe(t -> (put!(joins, t); publish(s, t * "snapshot", (n = 1,))), s)
        on_unsubscribe(t -> put!(leaves, t), s)
        a = Client(discover(joinpath(dir, "pub.toml")))
        b = Client(discover(joinpath(dir, "pub.toml")))
        try
            ga = Channel{Any}(Inf); gb = Channel{Any}(Inf)
            subscribe((t, v) -> put!(ga, (t, v)), a, "part/")
            @test take!(joins) == "part/"
            @test take!(ga) == ("part/snapshot", (n = 1,))
            @test subscribed(s, "part/3/") && !subscribed(s, "mix")
            subscribe((t, v) -> put!(gb, (t, v)), b, "part/")     # a newcomer to a held topic is announced too
            @test take!(joins) == "part/"
            @test take!(gb) == ("part/snapshot", (n = 1,))
            @test subscribers(s)["part/"] == 2
            publish(s, "part/3/", [1.0, 2.0])
            publish(s, "mix", :nobody)
            publish_bytes(s, "part/raw", UInt8[1, 2, 3])
            @test take!(ga) == ("part/snapshot", (n = 1,))   # b's snapshot reaches a as well
            @test take!(ga) == ("part/3/", [1.0, 2.0])
            @test take!(ga) == ("part/raw", UInt8[1, 2, 3])
            unsubscribe(a, "part/")
            sleep(0.1)
            @test !isready(leaves)                            # b still holds it
            close(b)
            @test take!(leaves) == "part/"
            @test !subscribed(s, "part/3/")
        finally
            close(a); close(b); close(s)
        end
    end

    @testset "a restarted server" begin
        dir = shortdir()
        s = Server(_ -> 1; name = "again", dir)
        c = Client(discover(joinpath(dir, "again.toml")); heartbeat = 0.2)
        ups = Threads.Atomic{Int}(0)
        on_connect(_ -> Threads.atomic_add!(ups, 1), c)
        got = Channel{Any}(Inf)
        try
            @test wait_connected(c)
            on_subscribe(t -> publish(s, "state", :first), s)
            subscribe((t, v) -> put!(got, v), c, "state")
            @test take!(got) === :first
            close(s)
            s = Server(_ -> 2; name = "again", dir)
            on_subscribe(t -> publish(s, "state", :second), s)
            @test take!(got) === :second                      # resubscribed on its own, and sent the state again
            @test eventually(() -> connected(c) && (try; call(c, nothing) == 2; catch; false; end))   # asked again until the new one answers
            @test eventually(() -> ups[] >= 2)
        finally
            close(c); close(s)
        end
    end

    @testset "a file this process left without a server: taken over; one a live server holds: refused" begin
        dir = shortdir()
        s = Server(_ -> 1; name = "left", dir); path = joinpath(dir, "left.toml")
        @test_throws ErrorException Server(_ -> 2; name = "left", dir)          # held by a server of this process
        lock(() -> delete!(ZMQService.SERVING, abspath(path)), ZMQService.SERVING_LOCK)   # as if this process's state started afresh
        s2 = Server(_ -> 3; name = "left", dir)
        try
            c = Client(discover(path)); @test eventually(() -> connected(c) && call(c, nothing) == 3); close(c)
        finally
            close(s2); close(s)
        end
    end

    @testset "a spawner that fails" begin
        s = Server(x -> x + 1; spawn = f -> error("no threads today"), endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0",
                   insecure = true)
        c = Client(ServiceInfo(s))
        try
            @test wait_connected(c)
            @test call(c, 1) == 2          # served on the default pool instead
            @test call(c, 2) == 3          # and the client's lane was not left waiting
        finally
            close(c); close(s)
        end
    end

    @testset "tcp: refused open unless asked for, encrypted with CURVE" begin
        any_port = (endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0")
        @test_throws ArgumentError Server(identity; any_port...)
        s = Server(x -> x * 2; any_port..., insecure = true)
        c = Client(ServiceInfo(s))
        try
            @test !endswith(s.endpoint, ":0")
            @test wait_connected(c)
            @test call(c, 21) == 42
        finally
            close(c); close(s)
        end

        spub, ssec = curve_keypair()
        @test curve_public(ssec) == spub
        s = Server(x -> x * 3; any_port..., curve = ServerCurve(ssec))
        good = Client(ServiceInfo(s); curve = ClientCurve(spub))
        plain = Client(ServiceInfo(s))
        try
            @test wait_connected(good) && call(good, 5) == 15
            @test !wait_connected(plain; timeout = 1.0)          # no key: the handshake never completes
        finally
            close(good); close(plain); close(s)
        end

        cpub, csec = curve_keypair()
        asked = String[]
        s = Server(x -> x + 100; any_port..., curve = ServerCurve(ssec; allow = k -> (push!(asked, k); k == cpub)))
        known = Client(ServiceInfo(s); curve = ClientCurve(spub; public = cpub, secret = csec))
        stranger = Client(ServiceInfo(s); curve = ClientCurve(spub))
        try
            @test wait_connected(known) && call(known, 1) == 101
            @test !wait_connected(stranger; timeout = 1.0)       # its key is not admitted
            @test cpub in asked && length(unique(asked)) >= 2
        finally
            close(known); close(stranger); close(s)
        end
    end

    @testset "a restricted client: named by its key, its bytes never deserialized" begin
        any_port = (endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0")
        spub, ssec = curve_keypair()
        (tpub, tsec), (rpub, rsec) = curve_keypair(), curve_keypair()
        named = Ref(true)                                   # whether `allow` still names the restricted key
        allow = k -> k == tpub ? true : (k == rpub && named[]) ? "bea" : false
        heard = Tuple{String,Vector{UInt8}}[]
        s = Server(x -> x * 2; any_port..., curve = ServerCurve(ssec; allow),
                   restricted = (name, b) -> (push!(heard, (name, b)); "to $name: " * String(copy(b))))
        trusted = Client(ServiceInfo(s); curve = ClientCurve(spub; public = tpub, secret = tsec))
        bea = Client(ServiceInfo(s); curve = ClientCurve(spub; public = rpub, secret = rsec))
        try
            @test wait_connected(trusted) && call(trusted, 21) == 42
            @test wait_connected(bea)                       # its heartbeat is answered without being read
            @test String(call_raw(bea, "hello")) == "to bea: hello"
            # A serialized request from it is not deserialized: the handler gets its bytes.
            req = ZMQService.encode(21)
            r = call_raw(bea, req)
            @test r[1:8] == codeunits("to bea: ") && last(heard) == ("bea", req)
            # Its `call` never reaches the handler, which would answer 42.
            @test (try call(bea, 21) catch e; e end) != 42
            @test all(h -> h[1] == "bea", heard)
            # Named no longer: a new connection with that key is refused.
            named[] = false
            again = Client(ServiceInfo(s); curve = ClientCurve(spub; public = rpub, secret = rsec))
            @test !wait_connected(again; timeout = 1.0)
            close(again)
        finally
            close(trusted); close(bea); close(s)
        end
        # Without a restricted handler, a restricted client's requests are refused.
        s = Server(identity; any_port..., curve = ServerCurve(ssec; allow = k -> k == rpub ? "bea" : false))
        bea = Client(ServiceInfo(s); curve = ClientCurve(spub; public = rpub, secret = rsec))
        try
            @test wait_connected(bea)
            @test_throws RemoteError call_raw(bea, "hello")
        finally
            close(bea); close(s)
        end
    end

    @testset "a socket's file removed while serving: bound afresh" begin
        dir = shortdir()
        s = Server(x -> x - 1; name = "heal", dir)
        c = connect_to(joinpath(dir, "heal.toml"); heartbeat = 0.2)
        try
            @test wait_connected(c) && call(c, 10) == 9
            rm(joinpath(dir, "heal.req"))
            @test eventually(() -> ispath(joinpath(dir, "heal.req")), 5.0)
            @test eventually(() -> (try call(c, 3; timeout = 0.5) == 2 catch; false end), 10.0)
        finally
            close(c); close(s)
        end
    end

    @testset "a server back on other ports: found again by its file" begin
        dir = shortdir()
        tcp = (endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0", insecure = true)
        s = Server(_ -> :first; name = "moves", dir, tcp...)
        c = connect_to(joinpath(dir, "moves.toml"); heartbeat = 0.2, down_after = 1.0)
        try
            @test wait_connected(c) && call(c, nothing) === :first
            old = s.endpoint
            close(s)
            s = Server(_ -> :second; name = "moves", dir, tcp...)
            @test s.endpoint != old
            @test eventually(() -> (try call(c, nothing; timeout = 0.5) === :second catch; false end), 10.0)
            @test c.endpoint == s.endpoint
        finally
            close(c); close(s)
        end
    end

    @testset "closed from its own callback" begin
        dir = shortdir()
        s = Server(identity; name = "self", dir)
        c = connect_to(joinpath(dir, "self.toml"))
        closed = Channel{Float64}(1)
        try
            subscribe((t, v) -> (t0 = time(); close(c); put!(closed, time() - t0)), c, "bye")
            on_subscribe(t -> publish(s, "bye", 1), s)
            @test wait_connected(c)
            ZMQService.unsubscribe(c, "bye"); subscribe((t, v) -> (t0 = time(); close(c); put!(closed, time() - t0)), c, "bye")
            @test take!(closed) < 1.0                       # the owner does not wait on itself
            @test !isopen(c)
        finally
            close(c); close(s)
        end
    end
end
