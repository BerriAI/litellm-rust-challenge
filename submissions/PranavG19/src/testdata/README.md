# Test-only PKI

These three DER files exist so `cargo test` can stand up a **real** rustls TLS
upstream on localhost and prove an end-to-end `https://` streaming request
through the router. They are loaded exclusively by `#[cfg(test)]` code
(`src/proxy_tests.rs`) and are not referenced by the `router` binary.

| file            | what it is                                                |
| --------------- | --------------------------------------------------------- |
| `ca.cert.der`   | throwaway P-256 CA, added to a **test-only** root store   |
| `leaf.cert.der` | `CN=localhost`, `SAN DNS:localhost, IP:127.0.0.1`, signed by that CA |
| `leaf.key.der`  | the leaf's PKCS#8 private key                             |

`leaf.key.der` is a published private key with no value: it signs nothing but a
localhost test listener, and no production code path can ever trust the CA above
it. Trust is granted the same way `build_state` grants it to the Mozilla root
program, by handing `tls::connector` a `RootCertStore`, so the tests exercise
the shipped verifier rather than bypassing it. This crate contains no
`danger_*` rustls API and no way to disable verification through configuration.

DER rather than PEM so the test needs no PEM parser.

Regenerate (validity runs to 2126, so this should not be needed):

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout ca.key.pem -out ca.cert.pem -days 36500 \
  -subj "/CN=litellm-router test CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"

openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout leaf.key.pem -out leaf.csr.pem -subj "/CN=localhost"

printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\nkeyUsage=critical,digitalSignature\n' > leaf.ext

openssl x509 -req -in leaf.csr.pem -CA ca.cert.pem -CAkey ca.key.pem \
  -days 36500 -sha256 -extfile leaf.ext -out leaf.cert.pem

openssl x509   -in ca.cert.pem   -outform DER -out ca.cert.der
openssl x509   -in leaf.cert.pem -outform DER -out leaf.cert.der
openssl pkcs8  -topk8 -nocrypt -in leaf.key.pem -outform DER -out leaf.key.der
```
