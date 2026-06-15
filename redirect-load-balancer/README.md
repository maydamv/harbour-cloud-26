# Redirect (HTTP 302) load balancer

A load balancer that distributes clients across several instances of the
homework-1 app (the StarHarbour Payments Service) using **HTTP 302 redirects**
instead of proxying. The balancer receives a request, picks a healthy backend,
and replies `302 Found` with a `Location` header pointing at that instance; the
client then talks to the instance directly.

```
                       302 Found
                 Location: http://host-b:8081/api/v1/payments
   client ───────────────────────────────────────────────▶  (then goes
        │                                                      straight to
        └── GET http://lb:8090/api/v1/payments ── load balancer  backend B)
                                                  │ round-robin over
                                                  │ HEALTHY backends only
                                       ┌──────────┴──────────┐
                                  instance A :8080      instance B :8081
```

## Design — the four questions

### 1. HTTP 302
Every non-admin request is answered with `302 Found` and a `Location` header
built as `chosen_backend + original_path_and_query`. The balancer sets
`Content-Length: 0` and no body. The client follows the redirect and from then
on communicates **directly** with the backend, so the balancer never carries
the actual payload — it only hands out redirects.

*Trade-offs (why a redirect LB is simple but limited):*
- The backend hosts are exposed to the client (the client sees the real URL).
- Balancing happens **per redirect**, not per request: if a client caches or
  reuses the redirected URL it will keep hitting the same instance.
- A `302` may cause some clients to turn a `POST` into a `GET`. If the method
  must be preserved, `307`/`308` are the correct codes — `302` is used here
  because the task asks for it.

### 2. How to get the list of available services (service discovery)
- **Static configuration (primary):** the `BACKENDS` environment variable is a
  comma-separated list of backend base URLs. Simple and predictable.
- **Self-registration (dynamic):** a backend can register itself at
  `POST /lb/register` with body `{"url": "http://host:port"}`. This is the
  pattern real systems use with a service registry (e.g. Consul/Eureka) so the
  pool can grow/shrink without restarting the balancer.

### 3. How to do the health check
A background thread **actively** polls each backend's health URL
(`HEALTH_PATH`, default `/`) every `HEALTH_INTERVAL` seconds with a timeout. A
backend is considered healthy if it answers with status `< 400`. To avoid
flapping, state only flips after a few consecutive results:
- `HEALTHY_THRESHOLD` consecutive passes → mark **UP**.
- `UNHEALTHY_THRESHOLD` consecutive fails → mark **DOWN**.

Only healthy backends are eligible for redirects; if none are healthy the
balancer returns `503`.

### 4. What algorithm to use
**Round-robin** across the currently healthy backends (default): simple, even,
and stateless enough for a redirect balancer. `ALGORITHM=random` is also
supported. Other options and when they fit: *least-connections* (uneven request
costs), *weighted* (instances of different sizes), *IP-hash* (sticky sessions) —
round-robin is the right default here because every instance is identical and
each redirect is independent.

## Run

```bash
# point it at your app instances (defaults to :8080 and :8081)
BACKENDS="http://localhost:8080,http://localhost:8081" python loadbalancer.py
```

The balancer listens on `:8090` (configurable with `LB_PORT`).

```bash
# see what it knows about its backends
curl -s http://localhost:8090/lb/status

# hit it a few times — watch the Location host alternate (round-robin)
for i in 1 2 3 4; do curl -s -o /dev/null -D - http://localhost:8090/api/v1/payments | grep -i '^location'; done

# follow the redirect all the way to the backend
curl -sL http://localhost:8090/

# register a new instance at runtime
curl -s -X POST http://localhost:8090/lb/register -d '{"url":"http://localhost:8082"}'
```

### Testing without the Java app

`mock_backends.py` starts tiny stand-in backends so you can exercise the
balancer (round-robin + health failover) instantly:

```bash
python mock_backends.py 8081 8082        # in one terminal
BACKENDS="http://localhost:8081,http://localhost:8082" python loadbalancer.py
```

Kill one mock backend and watch `/lb/status` mark it DOWN and the balancer stop
redirecting to it.

## Configuration

| Var | Default | Meaning |
|-----|---------|---------|
| `BACKENDS` | `:8080,:8081` | comma-separated backend base URLs |
| `LB_PORT` | `8090` | port the balancer listens on |
| `ALGORITHM` | `round_robin` | `round_robin` or `random` |
| `HEALTH_PATH` | `/` | path used for health checks |
| `HEALTH_INTERVAL` | `3` | seconds between health checks |
| `HEALTH_TIMEOUT` | `2` | health check timeout |
| `HEALTHY_THRESHOLD` | `1` | passes in a row to mark a backend UP |
| `UNHEALTHY_THRESHOLD` | `2` | fails in a row to mark a backend DOWN |
