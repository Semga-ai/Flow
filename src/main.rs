use std::{collections::{HashMap, HashSet}, env, net::SocketAddr, str::FromStr, sync::Arc, time::Instant};
use flow_util::roaming::{EnvMapper, RoamingMapper, TryIntoFrom, TryMutAsyncFrom};
use flow_protocol::codecs::FragmentCodec;
use bytes::BytesMut;
use futures::{StreamExt};
use proxy_protocol_rs::HeaderBuilder;
use tokio::{io::AsyncWriteExt, net::{TcpListener, TcpStream}, sync::{Mutex}};
use tokio_util::codec::{BytesCodec, FramedRead};


struct PingCache {
    pub tts: Instant,
    pub cash: BytesMut
}


#[tokio::main]
async fn main() {
    let _ = dotenvy::from_filename("flow-config.env");

    //
    //Primitives for work proxy core loop
    //

    let mapper = EnvMapper::try_into_from(env::var("ROAMING").expect("Roaming ENV is invalid!")).expect("Roaming ENV is invalid!");

    let mut ping_cache: HashMap<String, PingCache> = HashMap::new();
    let session_set: Arc<Mutex<HashSet<SocketAddr>>> = Arc::new(Mutex::new(HashSet::new()));

    let listener = TcpListener::bind(env::var("LISTENER").expect("Listener ENV is invalid!")).await.expect("Listener ENV is invalid!");
    let proxy_env = env::var("HAPROXY").unwrap_or(String::from(""));
    let ping_tts: u128 = env::var("PING_TTS").unwrap_or(String::from("0")).parse().unwrap();



    //
    //Proxy core loop
    //

    loop {

        //
        //Base tcp client part
        //

        let (socket, _) = listener.accept().await.unwrap();

        socket.set_nodelay(true).unwrap();
        let source = socket.peer_addr().unwrap();

        if session_set.lock().await.contains(&source) {
            eprintln!("{source} is already connected!");
            drop(socket);
            continue;
        }


        let (client_reader, mut client_writer) = socket.into_split();
        let mut reader_client_codec = FramedRead::new(client_reader, FragmentCodec {});


        //
        //Roaming logic part
        //

        let domain = RoamingMapper::try_mut_async_from(&mut reader_client_codec).await;
        
        if let Ok(vl) = domain && let Some(out) = mapper.get(&vl.domain) {

            //
            //Base tcp server part
            //

            let stream = TcpStream::connect(out).await.expect("Tcp {source} to {out} failed");
            stream.set_nodelay(true).unwrap();
            let (server_reader, mut server_writer) = stream.into_split();
            let mut server_reader = FramedRead::new(server_reader, FragmentCodec {});
            


            //
            //Proxy protocol env
            //

            if proxy_env.eq("v1") {
                server_writer.write_all(&HeaderBuilder::v1_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                server_writer.flush().await.unwrap();
            }
            if proxy_env.eq("v2") {
                server_writer.write_all(&HeaderBuilder::v2_proxy(source, SocketAddr::from_str(out).unwrap()).build()).await.unwrap();
                server_writer.flush().await.unwrap();
            }

            //
            //If the payload is ping
            //

            if (vl.bytes.last().unwrap() & 0xFF) == 1 {
                let status_client = reader_client_codec.next().await;

                if let Some(Ok(status)) = status_client {
                    let cache: Option<&PingCache> = ping_cache.get(&vl.domain);
                    match cache {
                        Some(me) => {
                            match me.tts.elapsed().as_millis() > ping_tts {

                                //
                                //Refresh the cashe
                                //
                                true => {
                                    let _ = server_writer.write_all(&vl.bytes).await;
                                    let _ = server_writer.flush().await;

                                    let _ = server_writer.write_all(&status.bytes).await;
                                    let _ = server_writer.flush().await;

                                    let res = server_reader.next().await;
                                    if let Some(Ok(frame)) = res {
                                        client_writer.write_all(&frame.bytes).await.unwrap();
                                        client_writer.flush().await.unwrap();
                                        ping_cache.insert(vl.domain, PingCache { tts: Instant::now(), cash: frame.bytes });
                                    }
                                }

                                //
                                //If the cache is valid
                                //
                                _ => {
                                    let _ = client_writer.write_all(&me.cash).await;
                                    client_writer.flush().await.unwrap();
                                }
                            }
                        }

                        //
                        //Only for first connection to domain
                        //
                        _ => {
                            //
                            //Refresh the cashe
                            //
                            let _ = server_writer.write_all(&vl.bytes).await;
                            let _ = server_writer.flush().await;

                            let _ = server_writer.write_all(&status.bytes).await;
                            let _ = server_writer.flush().await;

                            let res = server_reader.next().await;
                            if let Some(Ok(frame)) = res {
                                client_writer.write_all(&frame.bytes).await.unwrap();
                                client_writer.flush().await.unwrap();
                                ping_cache.insert(vl.domain, PingCache { tts: Instant::now(), cash: frame.bytes });
                            }
                        }
                    }
                }


                let res = reader_client_codec.next().await;
                if let Some(Ok(frame)) = res {
                    client_writer.write_all(&frame.bytes).await.unwrap();
                    client_writer.flush().await.unwrap();
                }


                session_set.lock().await.remove(&source);
                drop(reader_client_codec);
                drop(client_writer);
                drop(server_reader);
                drop(server_writer);
                continue;
                } else {
                    
                let _ = server_writer.write_all(&vl.bytes).await;
                let _ = server_writer.flush().await;


                let ss = Arc::clone(&session_set);
                tokio::spawn( async move {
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
                            ss.lock().await.remove(&source);
                            task2.abort();
                        }
                        _ = &mut task2 => {
                            ss.lock().await.remove(&source);
                            task1.abort();
                        }
                    }
                });
            }
        } else {
            session_set.lock().await.remove(&source);
            drop(reader_client_codec);
            drop(client_writer);
        }

    }
}