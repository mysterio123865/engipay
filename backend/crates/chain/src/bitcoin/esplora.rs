//! Esplora HTTP client that wraps [`UtxoWatcher`] as a [`ChainClient`].
//!
//! Esplora (`GET /blocks/tip/height`, `GET /address/:addr/txs`) gives us the
//! current block height and confirmed transactions for a set of custody
//! addresses. The [`BitcoinEsploraClient`] adapts those two calls to the
//! [`ChainClient`] interface so the generic [`watch_chain`] loop can drive it
//! just like Stellar or Base.

use std::time::Duration;

use engipay_core::Chain;
use reqwest::Client;
use serde::Deserialize;

use crate::{ChainClient, ChainError, ObservedDeposit};
use super::utxo::{ConfirmedTransaction, ScriptPubKey, TxOutput, Txid, UtxoWatcher, sats_to_money};

/// An Esplora-backed deposit watcher that implements [`ChainClient`].
pub struct BitcoinEsploraClient {
    base_url: String,
    http: Client,
    watcher: UtxoWatcher,
    custody_addresses: Vec<String>,
}

impl BitcoinEsploraClient {
    pub fn new(esplora_url: impl Into<String>, watcher: UtxoWatcher, custody_addresses: Vec<String>) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(20))
            .user_agent(concat!("engipay-chain/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("reqwest client build should not fail with these settings");
        Self {
            base_url: esplora_url.into().trim_end_matches('/').to_owned(),
            http,
            watcher,
            custody_addresses,
        }
    }
}

#[derive(Debug, Deserialize)]
struct EsploraVout {
    value: u64,
    scriptpubkey: String,
}

#[derive(Debug, Deserialize)]
struct EsploraStatus {
    confirmed: bool,
    block_height: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct EsploraTransaction {
    txid: String,
    vout: Vec<EsploraVout>,
    status: EsploraStatus,
}

#[derive(Debug, Deserialize)]
struct EsploraAddressStats {
    funded_txo_sum: u64,
    spent_txo_sum: u64,
}

#[derive(Debug, Deserialize)]
struct EsploraAddress {
    chain_stats: EsploraAddressStats,
}

impl BitcoinEsploraClient {
    /// Returns the total confirmed custody balance in satoshis.
    ///
    /// Queries `GET /address/:addr` for each custody address and sums
    /// `chain_stats.funded_txo_sum - chain_stats.spent_txo_sum`.
    pub async fn custody_balance_sats(&self) -> Result<u64, ChainError> {
        let mut total: u64 = 0;
        for addr in &self.custody_addresses {
            let url = format!("{}/address/{}", self.base_url, addr);
            let info: EsploraAddress = self
                .http
                .get(&url)
                .send()
                .await
                .map_err(|e| ChainError::Unavailable(e.to_string()))?
                .json()
                .await
                .map_err(|e| ChainError::Unavailable(format!("address parse error: {e}")))?;
            total = total.saturating_add(
                info.chain_stats
                    .funded_txo_sum
                    .saturating_sub(info.chain_stats.spent_txo_sum),
            );
        }
        Ok(total)
    }
}


    /// Broadcasts a signed raw transaction through Esplora's `POST /tx`.
    ///
    /// Esplora accepts the transaction as hexadecimal text and returns its
    /// transaction id. A transaction already known to the node is also a
    /// success: retrying the same signed transaction must not be treated as a
    /// permanent failure.
    ///
    /// Transport errors, rate limits and server errors are retryable. Other
    /// client errors are permanent transaction rejections.
    pub async fn broadcast(&self, raw_tx: &[u8], expected_txid: &Txid) -> Result<(), ChainError> {
        if raw_tx.is_empty() {
            return Err(ChainError::Rejected(
                "cannot broadcast an empty Bitcoin transaction".to_owned(),
            ));
        }

        let expected_txid = hex::encode(expected_txid.as_bytes());
        let url = format!("{}/tx", self.base_url);
        let response = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(hex::encode(raw_tx))
            .send()
            .await
            .map_err(|error| {
                ChainError::Unavailable(format!("Esplora broadcast request failed: {error}"))
            })?;

        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| {
                ChainError::Unavailable(format!(
                    "could not read Esplora broadcast response: {error}"
                ))
            })?;
        let response_txid = body.trim();

        if status.is_success() {
            if response_txid.eq_ignore_ascii_case(&expected_txid) {
                return Ok(());
            }
            return Err(ChainError::Rejected(format!(
                "Esplora returned transaction id {response_txid:?}, expected {expected_txid}"
            )));
        }

        if status.is_client_error() && is_already_known_transaction(&body) {
            tracing::info!(
                txid = %expected_txid,
                "Bitcoin transaction is already known to Esplora"
            );
            return Ok(());
        }

        let reason = format!("Esplora returned HTTP {status}: {}", body.trim());
        if status.is_server_error()
            || status == reqwest::StatusCode::REQUEST_TIMEOUT
            || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        {
            return Err(ChainError::Unavailable(reason));
        }

        Err(ChainError::Rejected(reason))
    }
}

/// Recognises only Bitcoin Core's explicit duplicate-transaction responses.
/// Do not turn arbitrary HTTP 400 responses into success.
fn is_already_known_transaction(body: &str) -> bool {
    let body = body.to_ascii_lowercase();
    [
        "txn-already-in-mempool",
        "already in mempool",
        "txn-already-known",
        "already in block chain",
        "already in blockchain",
    ]
    .iter()
    .any(|message| body.contains(message))
}

impl ChainClient for BitcoinEsploraClient {
    fn chain(&self) -> Chain {
        Chain::Bitcoin
    }

    async fn latest_height(&self) -> Result<u64, ChainError> {
        let url = format!("{}/blocks/tip/height", self.base_url);
        let text = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ChainError::Unavailable(e.to_string()))?
            .text()
            .await
            .map_err(|e| ChainError::Unavailable(e.to_string()))?;
        text.trim()
            .parse::<u64>()
            .map_err(|e| ChainError::Unavailable(format!("unexpected tip response: {e}")))
    }

    async fn deposits_since(&self, height: u64) -> Result<Vec<ObservedDeposit>, ChainError> {
        let tip = self.latest_height().await?;
        let mut deposits = Vec::new();

        for address in &self.custody_addresses {
            let url = format!("{}/address/{}/txs", self.base_url, address);
            let raw_txs: Vec<EsploraTransaction> = self
                .http
                .get(&url)
                .send()
                .await
                .map_err(|e| ChainError::Unavailable(e.to_string()))?
                .json()
                .await
                .map_err(|e| ChainError::Unavailable(format!("address tx parse error: {e}")))?;

            // Keep txid → block_height mapping before consuming raw_txs.
            let height_by_txid: std::collections::HashMap<Txid, u64> = raw_txs
                .iter()
                .filter_map(|tx| tx.status.block_height.map(|h| (parse_txid(&tx.txid), h)))
                .collect();

            let confirmed: Vec<ConfirmedTransaction> = raw_txs
                .into_iter()
                .filter(|tx| {
                    tx.status.confirmed
                        && tx.status.block_height.map_or(false, |h| h >= height)
                })
                .map(|tx| {
                    let outputs = tx
                        .vout
                        .into_iter()
                        .map(|v| TxOutput {
                            value_sats: v.value,
                            script_pubkey: ScriptPubKey::new(
                                hex::decode(&v.scriptpubkey).unwrap_or_default(),
                            ),
                        })
                        .collect();
                    ConfirmedTransaction {
                        txid: parse_txid(&tx.txid),
                        outputs,
                    }
                })
                .collect();

            match self.watcher.inspect_confirmed(&confirmed) {
                Ok(detected) => {
                    for utxo in detected {
                        let block_height =
                            height_by_txid.get(&utxo.txid).copied().unwrap_or(height);
                        let confirmations = if tip >= block_height {
                            (tip - block_height + 1) as u32
                        } else {
                            0
                        };
                        deposits.push(ObservedDeposit {
                            address: utxo.address.clone(),
                            money: sats_to_money(utxo.value_sats),
                            reference: format!(
                                "bitcoin:{}-{}",
                                hex::encode(utxo.txid.as_bytes()),
                                utxo.vout
                            ),
                            confirmations,
                        });
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, address = %address, "bitcoin UTXO inspection error");
                }
            }
        }
        Ok(deposits)
    }
}

fn parse_txid(hex_str: &str) -> Txid {
    let bytes = hex::decode(hex_str).unwrap_or_default();
    let mut arr = [0u8; 32];
    let len = bytes.len().min(32);
    arr[..len].copy_from_slice(&bytes[..len]);
    Txid::from_bytes(arr)
}


#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod broadcast_tests {
    use super::*;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn client(server: &MockServer) -> BitcoinEsploraClient {
        BitcoinEsploraClient::new(server.uri(), UtxoWatcher::new(), Vec::new())
    }

    fn txid() -> Txid {
        Txid::from_bytes([0x11; 32])
    }

    fn txid_hex() -> String {
        hex::encode(txid().as_bytes())
    }

    #[tokio::test]
    async fn broadcasts_raw_transaction_hex_and_checks_returned_txid() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .and(body_string_contains("01020304"))
            .respond_with(ResponseTemplate::new(200).set_body_string(txid_hex()))
            .expect(1)
            .mount(&server)
            .await;

        client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_already_mempool_transaction_is_idempotent_success() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "sendrawtransaction RPC error: txn-already-in-mempool",
            ))
            .expect(1)
            .mount(&server)
            .await;

        client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_already_confirmed_transaction_is_idempotent_success() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "sendrawtransaction RPC error: Transaction already in block chain",
            ))
            .mount(&server)
            .await;

        client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_rejected_transaction_is_permanent() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "sendrawtransaction RPC error: min relay fee not met",
            ))
            .mount(&server)
            .await;

        let error = client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap_err();
        assert!(matches!(error, ChainError::Rejected(_)));
    }

    #[tokio::test]
    async fn a_temporary_esplora_failure_is_retryable() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .respond_with(ResponseTemplate::new(503).set_body_string("temporarily unavailable"))
            .mount(&server)
            .await;

        let error = client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap_err();
        assert!(matches!(error, ChainError::Unavailable(_)));
    }

    #[tokio::test]
    async fn mismatched_success_txid_is_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .respond_with(ResponseTemplate::new(200).set_body_string(hex::encode([0x22; 32])))
            .mount(&server)
            .await;

        let error = client(&server)
            .broadcast(&[1, 2, 3, 4], &txid())
            .await
            .unwrap_err();
        assert!(matches!(error, ChainError::Rejected(_)));
    }

    #[tokio::test]
    async fn empty_raw_transaction_is_rejected_without_a_request() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/tx"))
            .expect(0)
            .mount(&server)
            .await;

        let error = client(&server)
            .broadcast(&[], &txid())
            .await
            .unwrap_err();
        assert!(matches!(error, ChainError::Rejected(_)));
    }
}

