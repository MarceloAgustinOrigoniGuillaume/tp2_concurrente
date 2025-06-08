use tokio::io::{AsyncRead};

use futures::Stream;
use std::io;

use crate::common::event::Event;

pub async fn decode_next_event<R: AsyncRead + Unpin>(mut reader: R) -> Option<(io::Result<Event>, R)> {

    match Event::read_from(&mut reader).await {
        Ok(event) => Some((Ok(event), reader)),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
        Err(e) => Some((Err(e), reader)),
    }
}

pub fn events_stream<R: AsyncRead + Unpin + Send + 'static>(
    base_reader: R,
) -> impl Stream<Item = io::Result<Event>> {
    futures::stream::unfold(base_reader, decode_next_event)
}
