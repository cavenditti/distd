//! Admission is distinct from servicing bytes for a previously admitted release.
use super::*;
use distd_core::{item::Item, possession::Bitfield};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize, Deserialize)]
pub(crate) struct Retained {
    pub authority: String,
    pub certificate_pin: [u8; 32],
    pub expected: ItemMetadata,
    pub response: Vec<u8>,
}

#[derive(Clone)]
pub(crate) struct Accepted {
    pub item: Arc<Item>,
    pub authority: CanonicalServerUrl,
    pub certificate_pin: [u8; 32],
    response: Arc<proto::ManifestResponse>,
    sizes: Arc<Vec<usize>>,
    first: Arc<BTreeMap<Hash, usize>>,
}

impl Accepted {
    pub fn retained(&self) -> Retained {
        Retained {
            authority: self.authority.as_str().to_owned(),
            certificate_pin: self.certificate_pin,
            expected: self.item.metadata.clone(),
            response: self.response.encode_to_vec(),
        }
    }
}

impl Server {
    pub(crate) async fn accept_revision(
        &self,
        artifact_id: &str,
    ) -> Result<Accepted, ServerRequest> {
        let expected = self
            .metadata_item(artifact_id)
            .await
            .ok_or(ServerRequest::UnexpectedMessage)?;
        require_requested_catalog_identity(artifact_id, &expected)?;
        let transport = self.shared.read().await.transport.clone();
        let pending = transport
            .open_sync(proto::ManifestRequest {
                artifact_id: artifact_id.to_owned(),
                version: Some(u64::from(expected.revision)),
            })
            .await?;
        let PendingSync {
            manifest,
            continuation,
        } = pending;
        // No possession is sent. Drop/abort also handles cancellation.
        continuation.abort();
        let server = self.clone();
        tokio::task::spawn_blocking(move || {
            server.prepare_accepted(manifest.decode()?, expected, true)
        })
        .await
        .map_err(|_| ServerRequest::PublisherVerificationWorker)?
    }

    pub(crate) fn restore_accepted(&self, retained: Retained) -> Result<Accepted, ServerRequest> {
        if retained.authority != self.url.as_str()
            || retained.certificate_pin != self.certificate_pin()
        {
            return Err(ServerRequest::UnexpectedMessage);
        }
        let response = proto::ManifestResponse::decode(retained.response.as_slice())
            .map_err(|_| ServerRequest::UnexpectedMessage)?;
        // Only called for this session's private durable admission records. Recheck
        // current publisher trust/signature, but do not propose the release as an update.
        self.prepare_accepted(response, retained.expected, false)
    }

    fn prepare_accepted(
        &self,
        response: proto::ManifestResponse,
        expected: ItemMetadata,
        new_update: bool,
    ) -> Result<Accepted, ServerRequest> {
        let (manifest, chunks, sizes, _, authorization, _, _) =
            verify_manifest_response_with_basis(
                response.clone(),
                &expected,
                LocalChunkBasis::default(),
                &self.publisher_policy,
            )?;
        if new_update {
            authorize_rollback(
                &self.rollback_state,
                &self.url,
                &manifest.artifact_id,
                authorization,
            )?;
        }
        let mut first = BTreeMap::new();
        for (index, chunk) in chunks.iter().enumerate() {
            first.entry(chunk.hash).or_insert(index);
        }
        Ok(Accepted {
            item: Arc::new(Item {
                metadata: expected,
                manifest,
                chunks,
            }),
            authority: self.url.clone(),
            certificate_pin: self.certificate_pin(),
            response: Arc::new(response),
            sizes: Arc::new(sizes),
            first: Arc::new(first),
        })
    }

    pub(crate) async fn fetch_accepted(
        &self,
        accepted: &Accepted,
        requested: &[ChunkInfo],
    ) -> Result<(Vec<(ChunkInfo, ReceivedChunk)>, u64), ServerRequest> {
        if accepted.authority != self.url || accepted.certificate_pin != self.certificate_pin() {
            return Err(ServerRequest::UnexpectedMessage);
        }
        let mut indices = BTreeSet::new();
        let mut bytes = 0u64;
        for chunk in requested {
            let index = *accepted
                .first
                .get(&chunk.hash)
                .ok_or(ServerRequest::UnexpectedMessage)?;
            if accepted.item.chunks[index] != *chunk {
                return Err(ServerRequest::UnexpectedMessage);
            }
            if indices.insert(index) {
                bytes = bytes
                    .checked_add(chunk.size)
                    .ok_or(ServerRequest::UnexpectedMessage)?;
            }
        }
        enforce_sync_memory_budget(bytes, self.max_sync_payload_bytes)?;
        if indices.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let transport = self.shared.read().await.transport.clone();
        let PendingSync {
            manifest,
            continuation,
        } = transport
            .open_sync(proto::ManifestRequest {
                artifact_id: accepted.item.manifest.artifact_id.clone(),
                version: Some(accepted.item.manifest.version),
            })
            .await?;
        let expected_response = accepted.response.clone();
        // The V1 wire sends the manifest on each stream. Compare the exact admitted
        // response without recomputing trees, signatures or advancing rollback state.
        let checked = tokio::task::spawn_blocking(move || {
            if manifest.decode()? != *expected_response {
                return Err(ServerRequest::UnexpectedMessage);
            }
            Ok(())
        })
        .await;
        match checked {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                continuation.abort();
                return Err(error);
            }
            Err(_) => {
                continuation.abort();
                return Err(ServerRequest::PublisherVerificationWorker);
            }
        }
        let mut possession = Bitfield::empty(accepted.item.manifest.chunk_count);
        for index in 0..accepted.item.chunks.len() {
            if !indices.contains(&index) {
                possession.set(index as u32);
            }
        }
        let (received, wire) = continuation
            .send_possession_and_collect_chunks_shared(
                proto::PossessionBitfield {
                    bitfield: possession.to_bytes(),
                },
                &accepted.sizes,
            )
            .await?;
        if received.len() != indices.len() {
            return Err(ServerRequest::UnexpectedMessage);
        }
        let mut result = Vec::with_capacity(received.len());
        for (index, data) in indices.into_iter().zip(received) {
            let chunk = accepted.item.chunks[index];
            if data.len() as u64 != chunk.size
                || distd_core::hash::hash(data.as_ref()) != chunk.hash
            {
                return Err(ServerRequest::BadHash);
            }
            result.push((chunk, data));
        }
        Ok((result, wire))
    }
}
