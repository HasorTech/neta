# HTTPS Identity Fixtures

These certificates are public, self-signed test fixtures using the existing
`neta-lab/nhttp/src/test/resources/ssl/interop-localhost.key`, not production credentials. Each is trusted explicitly by the test so a failed exchange demonstrates identity validation, not a missing trust anchor. Tests load all keys and certificates through JDK APIs and compare Neta with OkHttp against a Jetty TLS server.

All subjects have `CN=localhost`. Their subject alternative names are:

| File                           | SAN                                                                  |
|--------------------------------|----------------------------------------------------------------------|
| wrong.crt                      | DNS:identity.invalid, IP:127.0.0.2                                   |
| cn-only.crt                    | None                                                                 |
| ip-only.crt                    | IP:127.0.0.1                                                         |
| dns-ip.crt                     | DNS:127.0.0.1                                                        |
| ipv6.crt                       | IP:::1                                                               |
| partial-wildcard.crt           | DNS:local*                                                           |
| uri-only.crt                   | URI:https://localhost/identity                                       |
| mixed-last.crt                 | DNS:wrong.invalid, URI:https://wrong.invalid/identity, DNS:LOCALHOST |
| mixed-first.crt                | DNS:localhost, DNS:wrong.invalid, URI:https://wrong.invalid/identity |
| invalid-wildcard-and-exact.crt | DNS:local*, DNS:localhost                                            |

Generate with OpenSSL from the repository root, replacing the file name and SAN:

```sh
openssl req -x509 -key neta-lab/nhttp/src/test/resources/ssl/interop-localhost.key \
  -subj /CN=localhost -addext subjectAltName=DNS:identity.invalid,IP:127.0.0.2 \
  -days 3650 -out neta-lab/nhttp/src/test/resources/ssl/identity/wrong.crt
```

Omit `-addext` for the CN-only fixture. No certificate is installed in a system store. Quote the `subjectAltName` argument when it contains a wildcard. The mixed fixtures verify that a matching DNS SAN is sufficient regardless of its position or other nonmatching/invalid identifiers; URI SANs and the matching CN cannot replace a DNS SAN.
