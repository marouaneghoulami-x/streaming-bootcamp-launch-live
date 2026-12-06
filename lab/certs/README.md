# Corporate proxy? Put your company's root CA here.

If `docker compose up --build` fails with a certificate error (pip: "self-signed certificate in certificate chain"),
your network inspects TLS traffic. Ask IT for the root CA certificate (PEM format), save it in this folder with a
`.crt` extension, and build again: the image adds the `.crt` files of this folder to its trust store.
Never "fix" it by disabling certificate checks (`--trusted-host`): that removes the protection for good.
