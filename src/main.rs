mod codecs;
mod roaming;

use std::{collections::{HashMap, HashSet}, env, net::SocketAddr, str::FromStr, time::{Instant}};
use crate::{codecs::FragmentCodec, roaming::{EnvMapper, RoamingMapper, TryIntoFrom, TryMutAsyncFrom}};
use bytes::BytesMut;
use futures::StreamExt;
use proxy_protocol_rs::HeaderBuilder;
use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}, sync::RwLock};
use tokio_util::codec::{BytesCodec, FramedRead};


struct PingCash {
    pub tts: Instant,
    pub cash: BytesMut
}




#[tokio::main]
async fn main() {
    let mapper = Box::leak(
            Box::new(
                EnvMapper::try_into_from(env::var("ROAMING").expect("Roaming env mapper is errored")).expect("Roaming env mapper is errored")
            )
        );
    let mut connections_set: HashSet<SocketAddr> = HashSet::new();
    let ping_cash: &mut RwLock<HashMap<String, PingCash>> = Box::leak(Box::new(RwLock::new(HashMap::new())));


    let listener = TcpListener::bind(env::var("LISTENER").expect("Listener ENV is invalid!")).await.expect("Listener ENV is invalid!");
    let proxy_env = env::var("HAPROXY").unwrap_or(String::from(""));
    let ping_tts: u128 = env::var("PING_TTS").unwrap_or(String::from("0")).parse().unwrap();


    loop {
        let (socket, _) = listener.accept().await.unwrap();
        if connections_set.contains(&socket.peer_addr().unwrap()) {
            drop(socket);
            continue;
        }


        socket.set_nodelay(true).unwrap();
        let source = socket.peer_addr().unwrap();

        connections_set.insert(source);

        let (client_reader, mut client_writer) = socket.into_split();
        let mut reader_client_codec = FramedRead::new(client_reader, FragmentCodec {});


        let domain = RoamingMapper::try_mut_async_from(&mut reader_client_codec).await;

        
        if let Ok(vl) = domain && let Some(out) = mapper.get(&vl.domain) {
            let stream = TcpStream::connect(out).await.expect("Tcp connect to {out} failed");
            stream.set_nodelay(true).unwrap();
            let (server_reader, mut server_writer) = stream.into_split();
            let mut server_reader = FramedRead::new(server_reader, FragmentCodec {});
            
            
            if (vl.bytes.last().unwrap() & 0xFF) == 1 {
                if proxy_env.eq("v1") {
                    server_writer.write_all(&HeaderBuilder::v1_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                    server_writer.flush().await.unwrap();
                }
                if proxy_env.eq("v2") {
                    server_writer.write_all(&HeaderBuilder::v2_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                    server_writer.flush().await.unwrap();
                }


                server_writer.write_all(&vl.bytes).await.unwrap();
                server_writer.flush().await.unwrap();


                if let Some(Ok(q)) = reader_client_codec.next().await {


                    server_writer.write_all(&q.bytes).await.unwrap();
                    server_writer.flush().await.unwrap();


                    let mp = ping_cash.read().await;
                    let cash = mp.get(&vl.domain);
                    match cash {
                        Some(me) => {
                            if me.tts.elapsed().as_millis() > ping_tts {
                                drop(mp);

                                let res = server_reader.next().await;
                                if let Some(Ok(frame)) = res {
                                    let mut mp = ping_cash.write().await;
                                    client_writer.write_all(&frame.bytes).await.unwrap();
                                    client_writer.flush().await.unwrap();
                                    mp.insert(vl.domain, PingCash { tts: Instant::now(), cash: frame.bytes }).unwrap();
                                } else {
                                    drop(reader_client_codec);
                                    drop(client_writer);
                                    drop(server_reader);
                                    drop(server_writer);
                                    continue;
                                }
                            } else {
                                client_writer.write_all(&me.cash).await.unwrap();
                                client_writer.flush().await.unwrap();
                            }
                        }
                        _ => {
                            drop(mp);

                            let res = server_reader.next().await;
                            if let Some(Ok(frame)) = res {
                                let mut mp = ping_cash.write().await;
                                client_writer.write_all(&frame.bytes).await.unwrap();
                                client_writer.flush().await.unwrap();
                                mp.insert(vl.domain, PingCash { tts: Instant::now(), cash: frame.bytes });
                            } else {
                                drop(reader_client_codec);
                                drop(client_writer);
                                drop(server_reader);
                                drop(server_writer);
                                continue;
                            }
                        }
                    }

                    if let Some(Ok(q)) = reader_client_codec.next().await {
                        server_writer.write_all(&q.bytes).await.unwrap();
                        server_writer.flush().await.unwrap();

                        if let Some(Ok(q)) = server_reader.next().await {
                            client_writer.write_all(&q.bytes).await.unwrap();
                            client_writer.flush().await.unwrap();
                        }
                    }
                }
            } else {
                if proxy_env.eq("v1") {
                    server_writer.write_all(&HeaderBuilder::v1_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                    server_writer.flush().await.unwrap();
                }
                if proxy_env.eq("v2") {
                    server_writer.write_all(&HeaderBuilder::v2_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                    server_writer.flush().await.unwrap();
                }
                server_writer.write_all(&vl.bytes).await.unwrap();
                server_writer.flush().await.unwrap();


                let mut task1 = tokio::spawn(async move {
                    let mut cd = reader_client_codec.map_decoder(|_| BytesCodec::new());

                    while let Some(Ok(frame)) = cd.next().await {
                        if server_writer.write_all(&frame).await.is_err() {
                            break;
                        }
                        if server_writer.flush().await.is_err() {
                            break;
                        }
                    }
                });

                let mut task2 = tokio::spawn(async move {
                    while let Some(Ok(frame)) = server_reader.next().await {
                        if client_writer.write_all(&frame.bytes).await.is_err() {
                            break;
                        }
                        if client_writer.flush().await.is_err() {
                            break;
                        }
                    }
                });

                tokio::select! {
                    _ = &mut task1 => {
                        connections_set.remove(&source);
                        task2.abort();
                    }
                    _ = &mut task2 => {
                        connections_set.remove(&source);
                        task1.abort();
                    }
                }
            }
        } else {
            connections_set.remove(&source);
            drop(reader_client_codec);
            drop(client_writer);
        }

    }
}