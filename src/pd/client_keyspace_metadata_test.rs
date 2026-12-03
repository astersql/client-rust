// Copyright 2026 AsterSQL.

use super::*;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tonic::codegen::{http, Body, BoxFuture, StdError};
use tonic::server::{Grpc, NamedService, StreamingService, UnaryService};
use tonic::transport::server::Connected;

use crate::proto::pdpb;

type Headers = Arc<Mutex<Vec<Option<String>>>>;

#[derive(Clone)]
struct RpcBoundary {
    endpoint: String,
    headers: Headers,
    tso_started: Option<Arc<Notify>>,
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

struct OpenTso(Arc<Notify>);

impl StreamingService<pdpb::TsoRequest> for OpenTso {
    type Response = pdpb::TsoResponse;
    type ResponseStream =
        futures::stream::Pending<std::result::Result<Self::Response, tonic::Status>>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;

    fn call(&mut self, _: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>) -> Self::Future {
        self.0.notify_one();
        Box::pin(async { Ok(tonic::Response::new(futures::stream::pending())) })
    }
}

macro_rules! rpc_service {
    ($service:ident, $name:literal, $method:literal, $handler:ident $(, $tso:literal)?) => {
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
                $(
                    if request.uri().path() == $tso {
                        if let Some(started) = self.0.tso_started.clone() {
                            return Box::pin(async move {
                                Ok(Grpc::new(tonic::codec::ProstCodec::default())
                                    .streaming(OpenTso(started), request)
                                    .await)
                            });
                        }
                    }
                )?
                if request.uri().path() != concat!("/", $name, "/", $method) {
                    return Box::pin(async {
                        Ok(tonic::Status::unimplemented("not used by this test").into_http())
                    });
                }
                let boundary = self.0.clone();
                Box::pin(async move {
                    if $method == "LoadKeyspace" {
                        if let Some(started) = &boundary.tso_started {
                            started.notified().await;
                        }
                    }
                    let handler = Unary(move |request| boundary.$handler(request));
                    Ok(Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(handler, request)
                        .await)
                })
            }
        }
    };
}

rpc_service!(Pd, "pdpb.PD", "GetMembers", members, "/pdpb.PD/Tso");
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
        use keyspacepb::KeyspaceState;

        let (id, state) = match name.as_str() {
            "DEFAULT" => (0, KeyspaceState::Enabled as i32),
            "tenant" => (42, KeyspaceState::Enabled as i32),
            "legacy-null" => (u32::MAX, KeyspaceState::Enabled as i32),
            "disabled" => (42, KeyspaceState::Disabled as i32),
            "archived" => (42, KeyspaceState::Archived as i32),
            "tombstone" => (42, KeyspaceState::Tombstone as i32),
            "unknown" => (42, 999),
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
                state,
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

struct TrackedConnection {
    stream: TcpStream,
    active: Arc<AtomicUsize>,
}

impl Connected for TrackedConnection {
    type ConnectInfo = ();

    fn connect_info(&self) {}
}

impl Drop for TrackedConnection {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

impl AsyncRead for TrackedConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for TrackedConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn keyspace_metadata_constructors_reject_non_enabled_and_close_pd() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let boundary = RpcBoundary {
        endpoint: endpoint.clone(),
        headers: Headers::default(),
        tso_started: Some(Arc::new(Notify::new())),
    };
    let active = Arc::new(AtomicUsize::new(0));
    let opened = Arc::new(AtomicUsize::new(0));
    let incoming = futures::stream::unfold(
        (listener, active.clone(), opened.clone()),
        |(listener, active, opened)| async move {
            let connection = listener.accept().await.map(|(stream, _)| {
                opened.fetch_add(1, Ordering::SeqCst);
                active.fetch_add(1, Ordering::SeqCst);
                TrackedConnection {
                    stream,
                    active: active.clone(),
                }
            });
            Some((connection, (listener, active, opened)))
        },
    );
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(Pd(boundary.clone()))
            .add_service(Keyspace(boundary))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            }),
    );

    for is_raw in [true, false] {
        for (name, state) in [
            ("disabled", "DISABLED"),
            ("archived", "ARCHIVED"),
            ("tombstone", "TOMBSTONE"),
            ("unknown", "999"),
        ] {
            let previous_opened = opened.load(Ordering::SeqCst);
            let config = Config::default().with_keyspace(name);
            let endpoints = vec![endpoint.clone()];
            let error = if is_raw {
                crate::RawClient::new_with_config(endpoints, config)
                    .await
                    .err()
            } else {
                crate::TransactionClient::new_with_config(endpoints, config)
                    .await
                    .err()
            }
            .unwrap_or_else(|| panic!("client accepted keyspace {name}"));
            assert_eq!(
                error.to_string(),
                format!("keyspace {name:?} is not enabled (state={state})")
            );
            assert!(opened.load(Ordering::SeqCst) > previous_opened);
            tokio::time::timeout(Duration::from_secs(5), async {
                while active.load(Ordering::SeqCst) != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("failed initialization must close all PD connections");
        }
    }

    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn keyspace_metadata_survives_store_reconnect() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let headers = Headers::default();
    let boundary = RpcBoundary {
        endpoint: endpoint.clone(),
        headers: headers.clone(),
        tso_started: None,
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
