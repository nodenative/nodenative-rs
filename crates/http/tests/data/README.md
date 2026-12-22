# Test certificates

Made with OpenSSL, whose fields of them `tests/certificate.rs` checks. Each `NAME.pem` comes from `NAME.cnf`:

```bash
openssl req -x509 -config tricky.cnf -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout /dev/null \
  -out tricky.pem -days 36500 -set_serial 0x0102ab
```

The serials: `0x0102ab` for `tricky`, `0x8001` for `t61`, `0` for `bmp`, and a random one for `names`. Then
`openssl x509 -in tricky.pem -noout -subject -issuer -serial -fingerprint -sha256 -nameopt RFC2253` gives what the
tests expect.
