//! TLS material for the integration tests, made fresh in a temporary directory on each run, so no
//! private key is ever kept in the repository.
//!
//! - `localhost-cert.pem` / `localhost-key.pem`: a self-signed server certificate for `localhost`.
//! - `client-ca.pem`: a CA that the server trusts for client certificates.
//! - `client-cert.pem` / `client-key.pem`: a client certificate for `nusadb-root`, signed by it.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};

/// The directory holding the files above, created once per test binary.
pub fn dir() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("nusadb_test_certs_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        write_all(&dir);
        dir
    })
}

/// The path of one of the files above.
pub fn path(name: &str) -> PathBuf {
    dir().join(name)
}

fn named(common_name: &str) -> DistinguishedName {
    let mut name = DistinguishedName::new();
    name.push(DnType::CommonName, common_name);
    name
}

fn write_all(dir: &Path) {
    let write = |name: &str, pem: String| std::fs::write(dir.join(name), pem).unwrap();

    let server_key = KeyPair::generate().unwrap();
    let mut server = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    server.distinguished_name = named("localhost");
    server.is_ca = IsCa::ExplicitNoCa;
    server.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    write(
        "localhost-cert.pem",
        server.self_signed(&server_key).unwrap().pem(),
    );
    write("localhost-key.pem", server_key.serialize_pem());

    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.distinguished_name = named("nusadb test client CA");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    write("client-ca.pem", ca_cert.pem());

    let client_key = KeyPair::generate().unwrap();
    let mut client = CertificateParams::new(Vec::<String>::new()).unwrap();
    client.distinguished_name = named("nusadb-root");
    client.is_ca = IsCa::ExplicitNoCa;
    client.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    client.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    write(
        "client-cert.pem",
        client
            .signed_by(&client_key, &ca_cert, &ca_key)
            .unwrap()
            .pem(),
    );
    write("client-key.pem", client_key.serialize_pem());
}
