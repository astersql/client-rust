// Copyright 2026 AsterSQL.

use super::*;
use std::sync::Mutex;
use tonic::codegen::{http, Body, BoxFuture, StdError};
use tonic::server::{Grpc, NamedService, UnaryService};

use crate::proto::pdpb;

type Headers = Arc<Mutex<Vec<Option<String>>>>;

#[derive(Clone)]
struct RpcBoundary {
    endpoint: String,
    headers: Headers,
}

struct Unary<F>(F);

impl<Req, Resp, F> UnaryService<Req> for Unary<F>
where
    F: Fn(tonic::Request<Req>) -> Resp,
    Resp: Send + 'static,
{
    type Response = Resp;
    type Future = BoxFuture<tonic::Response<Resp>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<Req>) -> Self::Future {
        let response = (self.0)(request);
        Box::pin(async move { Ok(tonic::Response::new(response)) })
    }
}

macro_rules! rpc_service {
    ($service:ident, $name:literal, $method:literal, $handler:ident) => {
        #[derive(Clone)]
        struct $service(RpcBoundary);

        impl NamedService for $service {
            const NAME: &'static str = $name;
        }

        impl<B> tonic::codegen::Service<http::Request<B>> for $service
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, request: http::Request<B>) -> Self::Future {
                if request.uri().path() != concat!("/", $name, "/", $method) {
                    return Box::pin(async {
                        Ok(tonic::Status::unimplemented("not used by this test").into_http())
                    });
                }
                let boundary = self.0.clone();
                Box::pin(async move {
                    let handler = Unary(move |request| boundary.$handler(request));
                    Ok(Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(handler, request)
                        .await)
                })
            }
        }
    };
}

rpc_service!(Pd, "pdpb.PD", "GetMembers", members);
rpc_service!(Keyspace, "keyspacepb.Keyspace", "LoadKeyspace", keyspace);
rpc_service!(Tikv, "tikvpb.Tikv", "KvGet", get);

impl RpcBoundary {
    fn members(&self, _: tonic::Request<pdpb::GetMembersRequest>) -> pdpb::GetMembersResponse {
        let member = pdpb::Member {
            member_id: 1,
            client_urls: vec![self.endpoint.clone()],
            ..Default::default()
        };
        pdpb::GetMembersResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id: 1,
                ..Default::default()
            }),
            leader: Some(member.clone()),
            members: vec![member],
            ..Default::default()
        }
    }

    fn keyspace(
        &self,
        req: tonic::Request<keyspacepb::LoadKeyspaceRequest>,
    ) -> keyspacepb::LoadKeyspaceResponse {
        let name = req.into_inner().name;
        let id = match name.as_str() {
            "DEFAULT" => 0,
            "tenant" => 42,
            "legacy-null" => u32::MAX,
            _ => panic!("unexpected keyspace {name}"),
        };
        keyspacepb::LoadKeyspaceResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id: 1,
                ..Default::default()
            }),
            keyspace: Some(keyspacepb::KeyspaceMeta {
                name,
                id,
                ..Default::default()
            }),
        }
    }

    fn get(&self, req: tonic::Request<kvrpcpb::GetRequest>) -> kvrpcpb::GetResponse {
        let value = req.metadata().get("tikv-keyspace-id");
        self.headers
            .lock()
            .unwrap()
            .push(value.map(|v| v.to_str().unwrap().to_owned()));
        kvrpcpb::GetResponse::default()
    }
}

#[tokio::test]
async fn keyspace_metadata_survives_store_reconnect() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let headers = Headers::default();
    let boundary = RpcBoundary {
        endpoint: endpoint.clone(),
        headers: headers.clone(),
    };
    let incoming = futures::stream::unfold(listener, |listener| async {
        let connection = listener.accept().await.map(|(stream, _)| stream);
        Some((connection, listener))
    });
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(Pd(boundary.clone()))
            .add_service(Keyspace(boundary.clone()))
            .add_service(Tikv(boundary))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            }),
    );

    for (name, expected) in [
        (Some("tenant"), Some("42")),
        (Some("DEFAULT"), Some("0")),
        (None, None),
        (Some("legacy-null"), None),
    ] {
        let mut config = Config::default();
        if let Some(name) = name {
            config = config.with_keyspace(name);
        }
        let pd = PdRpcClient::connect(&[endpoint.clone()], config, true)
            .await
            .unwrap();
        for _ in 0..2 {
            let store = pd.kv_client(&endpoint).await.unwrap();
            store
                .dispatch(&kvrpcpb::GetRequest::default())
                .await
                .unwrap();
            pd.invalidate_kv_client_cache(&endpoint).await;
        }
        let mut headers = headers.lock().unwrap();
        assert_eq!(
            headers.drain(..).collect::<Vec<_>>(),
            vec![expected.map(str::to_owned); 2],
            "keyspace {name:?}"
        );
    }

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
