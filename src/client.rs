use std::{sync::{Arc, atomic::AtomicU8}, time::Duration};

use futures::StreamExt;
use futures_core::Stream;
use tokio::{io::{AsyncWrite, AsyncWriteExt}, time::timeout};

use crate::{codecs::PacketFrame, impl_client::ImplClient};



pub struct Client<T: Stream<Item = Result<PacketFrame, std::io::Error>>, D: AsyncWrite> 
{
    inner: ImplClient<T, D>
}



impl <T, D> Client<T, D> 
where
    T: Stream<Item = Result<PacketFrame,std::io::Error>> + Unpin,
    D: AsyncWrite + Unpin
{
    /// Creates a new [`Client<T, D>`].
    pub fn new(reader: T, writer: D) -> Client<T, D> {
        Client {
            inner: ImplClient::new(reader, writer)
        }
    }

    pub async fn foo(mut self: Self) {

        while let Some(raw) = self.inner.next().await {
            match raw {
                Ok(mut frame) => {
                    self.inner.write_all_buf(&mut frame.bytes).await.unwrap();
                    self.inner.flush().await.unwrap();
                }
                Err(e) => {
                    break;
                }
            }
        }
    }
}