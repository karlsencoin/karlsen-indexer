use kaspa_p2p_lib::common::ProtocolError;
use kaspa_p2p_lib::pb::karlsend_message::Payload;
use kaspa_p2p_lib::pb::{KarlsendMessage, VersionMessage};
use kaspa_p2p_lib::{ConnectionInitializer, IncomingRoute, KarlsendHandshake, KarlsendMessagePayloadType, Router};
use simply_kaspa_cli::cli_args::CliArgs;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc::Sender;
use tonic::async_trait;
use uuid::Uuid;

pub struct P2pInitializer {
    cli_args: CliArgs,
    sender: Sender<KarlsendMessage>,
}

impl P2pInitializer {
    pub fn new(cli_args: CliArgs, sender: Sender<KarlsendMessage>) -> Self {
        P2pInitializer { cli_args, sender }
    }
}

#[async_trait]
impl ConnectionInitializer for P2pInitializer {
    async fn initialize_connection(&self, router: Arc<Router>) -> Result<(), ProtocolError> {
        let mut handshake = KarlsendHandshake::new(&router);
        router.start();
        let sender = self.sender.clone();
        let version_msg = handshake.handshake(self.version_message()).await?;
        let mut incoming_route = subscribe_all(&router);
        tokio::spawn(async move {
            while let Some(msg) = incoming_route.recv().await {
                let _ = sender.send(msg).await;
            }
        });
        handshake.exchange_ready_messages().await?;
        self.sender.send(KarlsendMessage { request_id: 0, response_id: 0, payload: Some(Payload::Version(version_msg)) }).await.unwrap();
        Ok(())
    }
}

impl P2pInitializer {
    pub fn version_message(&self) -> VersionMessage {
        VersionMessage {
            protocol_version: 7,
            services: 0,
            timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64,
            address: None,
            id: Vec::from(Uuid::new_v4().as_bytes()),
            user_agent: format!("/{}:{}/", env!("CARGO_PKG_NAME"), self.cli_args.version()),
            disable_relay_tx: true,
            subnetwork_id: None,
            network: format!("kaspa-{}", self.cli_args.network.to_lowercase()),
        }
    }
}

fn subscribe_all(router: &Arc<Router>) -> IncomingRoute {
    router.subscribe(vec![
        KarlsendMessagePayloadType::Addresses,
        KarlsendMessagePayloadType::Block,
        KarlsendMessagePayloadType::Transaction,
        KarlsendMessagePayloadType::BlockLocator,
        KarlsendMessagePayloadType::RequestAddresses,
        KarlsendMessagePayloadType::RequestRelayBlocks,
        KarlsendMessagePayloadType::RequestTransactions,
        KarlsendMessagePayloadType::IbdBlock,
        KarlsendMessagePayloadType::InvRelayBlock,
        KarlsendMessagePayloadType::InvTransactions,
        KarlsendMessagePayloadType::Ping,
        KarlsendMessagePayloadType::Pong,
        // KarlsendMessagePayloadType::Verack,
        // KarlsendMessagePayloadType::Version,
        KarlsendMessagePayloadType::TransactionNotFound,
        KarlsendMessagePayloadType::Reject,
        KarlsendMessagePayloadType::PruningPointUtxoSetChunk,
        KarlsendMessagePayloadType::RequestIbdBlocks,
        KarlsendMessagePayloadType::UnexpectedPruningPoint,
        KarlsendMessagePayloadType::IbdBlockLocator,
        KarlsendMessagePayloadType::IbdBlockLocatorHighestHash,
        KarlsendMessagePayloadType::RequestNextPruningPointUtxoSetChunk,
        KarlsendMessagePayloadType::DonePruningPointUtxoSetChunks,
        KarlsendMessagePayloadType::IbdBlockLocatorHighestHashNotFound,
        KarlsendMessagePayloadType::BlockWithTrustedData,
        KarlsendMessagePayloadType::DoneBlocksWithTrustedData,
        KarlsendMessagePayloadType::RequestPruningPointAndItsAnticone,
        KarlsendMessagePayloadType::BlockHeaders,
        KarlsendMessagePayloadType::RequestNextHeaders,
        KarlsendMessagePayloadType::DoneHeaders,
        KarlsendMessagePayloadType::RequestPruningPointUtxoSet,
        KarlsendMessagePayloadType::RequestHeaders,
        KarlsendMessagePayloadType::RequestBlockLocator,
        KarlsendMessagePayloadType::PruningPoints,
        KarlsendMessagePayloadType::RequestPruningPointProof,
        KarlsendMessagePayloadType::PruningPointProof,
        // KarlsendMessagePayloadType::Ready,
        KarlsendMessagePayloadType::BlockWithTrustedDataV4,
        KarlsendMessagePayloadType::TrustedData,
        KarlsendMessagePayloadType::RequestIbdChainBlockLocator,
        KarlsendMessagePayloadType::IbdChainBlockLocator,
        KarlsendMessagePayloadType::RequestAntipast,
        KarlsendMessagePayloadType::RequestNextPruningPointAndItsAnticoneBlocks,
    ])
}
