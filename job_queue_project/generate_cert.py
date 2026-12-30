"""Generate a self-signed TLS certificate and private key for local/LAN testing."""

import argparse
import os
from pathlib import Path
from OpenSSL import crypto

BASE_DIR = Path(__file__).resolve().parent


def generate_certificate(server_ip: str, output_dir: Path = BASE_DIR) -> None:
    """Create a 2048-bit RSA key and X.509 certificate with a matching SAN."""
    key = crypto.PKey()
    key.generate_key(crypto.TYPE_RSA, 2048)

    cert = crypto.X509()
    cert.get_subject().CN = server_ip
    cert.set_serial_number(int.from_bytes(os.urandom(8), "big"))
    cert.gmtime_adj_notBefore(0)
    cert.gmtime_adj_notAfter(365 * 24 * 60 * 60)  # Valid for 1 year
    cert.set_issuer(cert.get_subject())
    cert.set_pubkey(key)

    san_value = f"IP:{server_ip}" if all(c.isdigit() or c == "." for c in server_ip) else f"DNS:{server_ip}"
    cert.add_extensions([
        crypto.X509Extension(b"subjectAltName", False, san_value.encode())
    ])
    cert.sign(key, "sha256")

    cert_path = output_dir / "server.crt"
    key_path = output_dir / "server.key"

    with open(cert_path, "wb") as f:
        f.write(crypto.dump_certificate(crypto.FILETYPE_PEM, cert))
    with open(key_path, "wb") as f:
        f.write(crypto.dump_privatekey(crypto.FILETYPE_PEM, key))

    print(f"SSL certificate generated for {san_value}")
    print(f"  Certificate : {cert_path}")
    print(f"  Private key : {key_path} (keep private — excluded by .gitignore)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate self-signed TLS certificate for the job queue server.")
    parser.add_argument(
        "--host",
        default=os.environ.get("SERVER_IP", "127.0.0.1"),
        help="Server IP address or hostname for CN/SAN (default: 127.0.0.1 or $SERVER_IP).",
    )
    args = parser.parse_args()
    generate_certificate(args.host)


if __name__ == "__main__":
    main()
