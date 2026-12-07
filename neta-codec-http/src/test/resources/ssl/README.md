# Loopback Interoperability Certificate

`interop-localhost.crt` and `interop-localhost.key` are public test fixtures, not production credentials. The self-signed certificate has DNS `localhost` and IP `127.0.0.1` subject alternative names. Cross-framework tests trust only this certificate and keep the independent clients' normal hostname verification enabled.

Regenerate both files together when necessary:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=localhost \
  -addext subjectAltName=DNS:localhost,IP:127.0.0.1 -days 3650 \
  -keyout interop-localhost.key -out interop-localhost.crt
```

Do not install this certificate in a system trust store or use this key outside tests.
