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
            @test eventually(() -> !connected(c), 6.0)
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
            @test eventually(() -> connected(c) && call(c, nothing) == 2)
            @test eventually(() -> ups[] >= 2)
        finally
            close(c); close(s)
        end
    end

    @testset "a spawner that fails" begin
        s = Server(x -> x + 1; spawn = f -> error("no threads today"), endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0")
        c = Client(ServiceInfo(s))
        try
            @test wait_connected(c)
            @test call(c, 1) == 2          # served on the default pool instead
            @test call(c, 2) == 3          # and the client's lane was not left waiting
        finally
            close(c); close(s)
        end
    end

    @testset "tcp" begin
        s = Server(x -> x * 2; endpoint = "tcp://127.0.0.1:0", pub_endpoint = "tcp://127.0.0.1:0")
        c = Client(ServiceInfo(s))
        try
            @test !endswith(s.endpoint, ":0")
            @test wait_connected(c)
            @test call(c, 21) == 42
        finally
            close(c); close(s)
        end
    end
end
