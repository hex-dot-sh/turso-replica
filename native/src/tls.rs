//! TLS for a replication, from PEM texts. The runtime's own TLS cannot be
//! reached from a package, so this is a rustls of the package's.

use std::sync::{Arc, OnceLock};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
    PROVIDER
        .get_or_init(|| Arc::new(rustls::crypto::ring::default_provider()))
        .clone()
}

/// The system's root certificates, read once.
fn system_roots() -> Arc<RootCertStore> {
    static ROOTS: OnceLock<Arc<RootCertStore>> = OnceLock::new();
    ROOTS
        .get_or_init(|| {
            let mut store = RootCertStore::empty();
            store.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            Arc::new(store)
        })
        .clone()
}

/// The certificates in a PEM text, or a message.
fn certificates(pem: &str, what: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let found: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(pem.as_bytes()).collect();
    match found {
        Ok(certs) if !certs.is_empty() => Ok(certs),
        Ok(_) => Err(format!(
            "{what} has no PEM certificate (-----BEGIN CERTIFICATE-----)"
        )),
        Err(e) => Err(format!("{what} is not valid PEM: {e}")),
    }
}

/// The settings of a replica, which checks the writer's certificate against
/// the authorities of `ca`, or the system's when it is empty.
pub(crate) fn client_config(ca: &str) -> Result<ClientConfig, String> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?;
    let roots = if ca.is_empty() {
        system_roots()
    } else {
        let mut roots = RootCertStore::empty();
        for cert in certificates(ca, "`ca`")? {
            roots
                .add(cert)
                .map_err(|e| format!("`ca` has a certificate that cannot be used: {e}"))?;
        }
        Arc::new(roots)
    };
    Ok(builder.with_root_certificates(roots).with_no_client_auth())
}

/// The settings of a writer: its key, and its certificate followed by those
/// that complete the chain.
pub(crate) fn server_config(key: &str, cert: &str) -> Result<ServerConfig, String> {
    let chain = certificates(cert, "`cert`")?;
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes())
        .map_err(|e| format!("`key` is not a PEM private key: {e}"))?;
    ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|e| format!("`key` and `cert` cannot be used together: {e}"))
}
