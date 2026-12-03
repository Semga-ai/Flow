mod codecs;
mod client;
mod impl_client;
mod roaming;

use std::{env, net::SocketAddr, str::FromStr, sync::{Arc, atomic::AtomicU8}};
use crate::{client::Client, codecs::FragmentCodec, roaming::{EnvMapper, RoamingMapper, TryIntoFrom, TryMutAsyncFrom}};
use proxy_protocol_rs::HeaderBuilder;
use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}};
use tokio_util::codec::FramedRead;

#[tokio::main]
async fn main() {
    let mapper = Box::leak(
            Box::new(
                EnvMapper::try_into_from(env::var("ROAMING").expect("Roaming env mapper is errored")).expect("Roaming env mapper is errored")
            )
        );

    let listener = TcpListener::bind(env::var("LISTENER").expect("Listener ENV is invalid!")).await.expect("Listener ENV is invalid!");
    let proxy_env = env::var("HAPROXY").unwrap_or(String::from("false"));

    loop {
        let (socket, _) = listener.accept().await.unwrap();

        socket.set_nodelay(true).unwrap();
        let source = socket.peer_addr().unwrap();
        let (client_reader, client_writer) = socket.into_split();

        let mut reader_client_codec = FramedRead::new(client_reader, FragmentCodec {});

        let domain = RoamingMapper::try_mut_async_from(&mut reader_client_codec).await;

        if let Ok(mut vl) = domain && let Some(out) = mapper.get(&vl.domain) {

            let mut stream = TcpStream::connect(out).await.expect("Tcp connect to {out} failed");
            stream.set_nodelay(true).unwrap();

            if (proxy_env.eq("v2")) {
                stream.write_all(&HeaderBuilder::v2_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                stream.flush().await.unwrap();
            }

            if (proxy_env.eq("v1")) {
                stream.write_all(&HeaderBuilder::v1_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                stream.flush().await.unwrap();
            }

            stream.write_all(&vl.bytes).await.unwrap();
            stream.flush().await.unwrap();


            let state = Arc::new(AtomicU8::new(0));
            let (server_reader, mut server_writer) = stream.into_split();
            
            let mut s2c_client = Client::new(FramedRead::new(server_reader, FragmentCodec {}), client_writer);
            
            let mut c2s_client = Client::new(reader_client_codec, server_writer);

            let mut task1 = tokio::spawn(async move {
                c2s_client.foo().await;
            });

            let mut task2 = tokio::spawn(async move {
                s2c_client.foo().await;
            });

            tokio::select! {
                _ = &mut task1 => {
                    task2.abort();
                }
                _ = &mut task2 => {
                    task1.abort();
                }
            }

        } else {
            drop(reader_client_codec);
            drop(client_writer);
        }

    }
}