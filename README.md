# ZMQService

A request service and a broadcast over [ZeroMQ](https://zeromq.org), between Julia processes.

- A `Server` answers requests (`handler(request) -> reply`), serving each client's in the order it sent
  them and different clients' at once, and publishes values under topics, told as subscribers come and go.
- A `Client` calls it, subscribes to its topics, keeps a heartbeat, and reconnects with its
  subscriptions when the server comes back.
- Servers on one machine are found through a small discovery file; TCP endpoints are encrypted and
  authenticated with CURVE.

Values cross as Julia `Serialization`, so both ends should run the same Julia and packages.

## Example

```julia
using ZMQService

dir = mktempdir()                                   # where the server's discovery file and IPC sockets go
s = Server(x -> x * 2; name = "doubler", dir)

c = Client(discover(joinpath(dir, "doubler.toml")))
wait_connected(c)
call(c, 21)                                         # 42

subscribe(c, "temp/") do topic, value
    println(topic, " => ", value)
end
sleep(0.2)                                          # a new subscription takes a moment to reach the server
publish(s, "temp/kitchen", 21.5)

close(c); close(s)
```

Over TCP, give the server a `ServerCurve` (keys from `curve_keypair()`) and its clients a `ClientCurve`
with the server's public key; an open TCP endpoint is refused unless `insecure = true`.

A server's `ServerCurve(secret; allow)` decides each client by its public key: `true` admits it trusted,
its requests deserialized for the handler; a name admits it restricted, its requests never deserialized
and answered as bytes by `Server(...; restricted = (name, bytes) -> bytes)`; anything else refuses it.
A restricted client calls with `call_raw(c, bytes)`. Who sent a request is known before anything in it
is read, from the CURVE handshake, so a key that is not trusted never has its bytes deserialized.

## License

MIT (see `LICENSE`).
