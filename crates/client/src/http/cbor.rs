//! CBOR scheme: `Accept`/`Content-Type: application/cbor` over
//! `common::Client`. Mirror of `json.rs`.

use crate::error::{Error, OpError, Result, classify};
use crate::{search_utxos, submit_tx};

use super::common::{self, Reply};
use crate::common::Backend;
use floe_dto_http::health::{HEALTH_PATH, HealthResponse, METRICS_PATH, MetricsResponse};
use floe_dto_http::query::{
    ReadDataRequest, ReadDataResponse, ReadTxRequest, ReadTxResponse, ReadUtxosRequest,
    ReadUtxosResponse, SearchUtxosRequest, SearchUtxosResponse,
};
use floe_dto_http::submit::SubmitTxResponse;
use floe_dto_http::{ErrorBody, Reason};

#[derive(Clone)]
pub struct Client {
    http: common::Client,
    base: String,
}

impl Client {
    pub async fn connect(server: &str) -> Result<Self> {
        Self::new(server)
    }

    pub(crate) fn new(server: &str) -> Result<Self> {
        Ok(Self {
            http: common::Client::new()?,
            base: common::base_url(server),
        })
    }

    async fn fetch<T: for<'b> minicbor::Decode<'b, ()>>(&self, path: &str) -> Result<T> {
        let reply = self.http.get(&self.base, path, "application/cbor").await?;
        decode(reply)
    }

    async fn post<Req: minicbor::Encode<()>>(
        &self,
        path: &str,
        req: &Req,
    ) -> Result<Reply> {
        let mut body = Vec::new();
        minicbor::encode(req, &mut body)?;
        self.http
            .post(
                &self.base,
                path,
                &body,
                "application/cbor",
                "application/cbor",
            )
            .await
    }

    async fn request<
        Req: minicbor::Encode<()>,
        Resp: for<'b> minicbor::Decode<'b, ()>,
        E: OpError,
    >(
        &self,
        path: &str,
        req: &Req,
    ) -> Result<Resp, E> {
        let reply = self.post(path, req).await.map_err(Error::widen)?;
        decode(reply)
    }

    /// floe's `not_found` -> `Ok(None)`, for `read_tx`/`read_data`.
    async fn request_opt<Req: minicbor::Encode<()>, Resp: for<'b> minicbor::Decode<'b, ()>>(
        &self,
        path: &str,
        req: &Req,
    ) -> Result<Option<Resp>> {
        let reply = self.post(path, req).await?;
        if !(200..300).contains(&reply.status) {
            return match minicbor::decode::<ErrorBody>(&reply.body) {
                Ok(b) if b.reason == Reason::NotFound => Ok(None),
                Ok(b) => Err(classify(b)),
                Err(_) => Err(unexpected(reply)),
            };
        }
        Ok(Some(minicbor::decode(&reply.body)?))
    }
}

/// A 2xx body decodes as `T`. Anything else is floe's typed error if
/// the body decodes as `ErrorBody` (sorted by `classify`), and
/// `UnexpectedHttp` if it doesn't -- never a message read out of bytes.
fn decode<T: for<'b> minicbor::Decode<'b, ()>, E: OpError>(reply: Reply) -> Result<T, E> {
    if !(200..300).contains(&reply.status) {
        return Err(match minicbor::decode::<ErrorBody>(&reply.body) {
            Ok(b) => classify(b),
            Err(_) => unexpected(reply),
        });
    }
    Ok(minicbor::decode(&reply.body)?)
}

fn unexpected<E>(reply: Reply) -> Error<E> {
    Error::UnexpectedHttp {
        status: reply.status,
        body: reply.body,
        server_build: reply.server_build,
    }
}

impl Backend for Client {
    async fn read_utxos(&mut self, req: ReadUtxosRequest) -> Result<ReadUtxosResponse> {
        self.request(floe_dto_http::query::READ_UTXOS_PATH, &req)
            .await
    }

    async fn search_utxos(
        &mut self,
        req: SearchUtxosRequest,
    ) -> Result<SearchUtxosResponse, search_utxos::Error> {
        self.request(floe_dto_http::query::SEARCH_UTXOS_PATH, &req)
            .await
    }

    async fn read_data(&mut self, req: ReadDataRequest) -> Result<Option<ReadDataResponse>> {
        self.request_opt(floe_dto_http::query::READ_DATA_PATH, &req)
            .await
    }

    async fn read_tx(&mut self, req: ReadTxRequest) -> Result<Option<ReadTxResponse>> {
        self.request_opt(floe_dto_http::query::READ_TX_PATH, &req)
            .await
    }

    async fn submit_tx(&mut self, raw: Vec<u8>) -> Result<SubmitTxResponse, submit_tx::Error> {
        let reply = self
            .http
            .post(
                &self.base,
                floe_dto_http::submit::SUBMIT_TX_PATH,
                &raw,
                "application/cbor",
                "application/cbor",
            )
            .await
            .map_err(Error::widen)?;
        decode(reply)
    }

    async fn get_health(&mut self) -> Result<HealthResponse> {
        self.fetch(HEALTH_PATH).await
    }

    async fn get_metrics(&mut self) -> Result<MetricsResponse> {
        self.fetch(METRICS_PATH).await
    }
}
